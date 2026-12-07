/*
 * This file is part of the KubeVirt project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Copyright The KubeVirt Authors.
 *
 */

package device_manager

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"google.golang.org/grpc"

	v1 "kubevirt.io/api/core/v1"
	"kubevirt.io/client-go/log"

	"kubevirt.io/kubevirt/pkg/util"
	pluginapi "kubevirt.io/kubevirt/pkg/virt-handler/device-manager/deviceplugin/v1beta1"
)

const (
	vfioDevicePath          = "/dev/vfio/"
	vfioMount               = "/dev/vfio/vfio"
	pciHealthRescanInterval = 5 * time.Second
)

var (
	pciBasePath     = "/sys/bus/pci/devices"
	vfioDevicesRoot = "/dev/vfio/devices"
)

type PCIDevice struct {
	pciID      string
	driver     string
	pciAddress string
	iommuGroup string
	numaNode   int
}

type PCIDevicePlugin struct {
	*DevicePluginBase
	iommuToPCIMap map[string]string
	pciDevices    []*PCIDevice
	seedHealth    sync.Once
	healthReady   chan struct{}
	groupHealth   map[string]*pciGroupHealth
}

func (dpi *PCIDevicePlugin) Start(stop <-chan struct{}) error {
	// Keep health snapshots and channels separate across registrations.
	run := NewPCIDevicePlugin(dpi.pciDevices, dpi.resourceName)
	run.deviceRoot, run.devicePath, run.socketPath = dpi.deviceRoot, dpi.devicePath, dpi.socketPath
	defer dpi.setInitialized(false)
	return run.start(stop, func() { dpi.setInitialized(true) })
}

func (dpi *PCIDevicePlugin) start(stop <-chan struct{}, ready func()) (err error) {
	logger := log.DefaultLogger()
	dpi.stop = stop

	err = dpi.cleanup()
	if err != nil {
		return err
	}

	sock, err := net.Listen("unix", dpi.socketPath)
	if err != nil {
		return fmt.Errorf("error creating GRPC server socket: %v", err)
	}

	dpi.server = grpc.NewServer([]grpc.ServerOption{}...)
	defer dpi.stopDevicePlugin()

	pluginapi.RegisterDevicePluginServer(dpi.server, dpi)

	errChan := make(chan error, 2)

	go func() {
		errChan <- dpi.server.Serve(sock)
	}()

	err = waitForGRPCServer(dpi.socketPath, connectionTimeout)
	if err != nil {
		return fmt.Errorf("error starting the GRPC server: %v", err)
	}

	err = dpi.register()
	if err != nil {
		return fmt.Errorf("error registering with device plugin manager: %v", err)
	}

	go func() {
		rescan := time.NewTicker(pciHealthRescanInterval)
		defer rescan.Stop()
		errChan <- dpi.healthCheck(rescan.C)
	}()

	ready()
	logger.Infof("%s device plugin started", dpi.resourceName)
	err = <-errChan

	return err
}

func NewPCIDevicePlugin(pciDevices []*PCIDevice, resourceName string) *PCIDevicePlugin {
	serverSock := SocketPath(strings.Replace(resourceName, "/", "-", -1))
	iommuToPCIMap := make(map[string]string)

	devs := constructDPIdevices(pciDevices, iommuToPCIMap)

	dpi := &PCIDevicePlugin{
		DevicePluginBase: &DevicePluginBase{
			devs:         devs,
			initialized:  false,
			lock:         &sync.Mutex{},
			socketPath:   serverSock,
			devicePath:   vfioDevicePath,
			resourceName: resourceName,
			deviceRoot:   util.HostRootMount,
			health:       make(chan deviceHealth),
			done:         make(chan struct{}),
			deregistered: make(chan struct{}),
		},
		iommuToPCIMap: iommuToPCIMap,
		pciDevices:    pciDevices,
		healthReady:   make(chan struct{}),
	}
	return dpi
}

func constructDPIdevices(pciDevices []*PCIDevice, iommuToPCIMap map[string]string) (devs []*pluginapi.Device) {
	for _, pciDevice := range pciDevices {
		iommuToPCIMap[pciDevice.iommuGroup] = pciDevice.pciAddress
		dpiDev := &pluginapi.Device{
			ID:     pciDevice.iommuGroup,
			Health: pluginapi.Healthy,
		}
		if pciDevice.numaNode >= 0 {
			numaInfo := &pluginapi.NUMANode{
				ID: int64(pciDevice.numaNode),
			}
			dpiDev.Topology = &pluginapi.TopologyInfo{
				Nodes: []*pluginapi.NUMANode{numaInfo},
			}
		}
		devs = append(devs, dpiDev)
	}
	return
}

func (dpi *PCIDevicePlugin) Allocate(_ context.Context, r *pluginapi.AllocateRequest) (*pluginapi.AllocateResponse, error) {
	resourceNameEnvVar := util.ResourceNameToEnvVar(v1.PCIResourcePrefix, dpi.resourceName)
	allocatedDevices := []string{}
	resp := new(pluginapi.AllocateResponse)
	containerResponse := new(pluginapi.ContainerAllocateResponse)

	for _, request := range r.ContainerRequests {
		deviceSpecs := make([]*pluginapi.DeviceSpec, 0)
		for _, devID := range request.DevicesIDs {
			// translate device's iommu group to its pci address
			devPCIAddress, exist := dpi.iommuToPCIMap[devID]
			if !exist {
				continue
			}
			allocatedDevices = append(allocatedDevices, devPCIAddress)
			deviceSpecs = append(deviceSpecs, formatVFIODeviceSpecs(devID)...)
			deviceSpecs = append(deviceSpecs, formatVFIOCdevDeviceSpecs(devPCIAddress)...)
		}
		containerResponse.Devices = deviceSpecs
		envVar := make(map[string]string)
		envVar[resourceNameEnvVar] = strings.Join(allocatedDevices, ",")

		containerResponse.Envs = envVar
		resp.ContainerResponses = append(resp.ContainerResponses, containerResponse)
	}
	return resp, nil
}

type pciGroupHealth struct {
	device *PCIDevice
	health string
}

func (dpi *PCIDevicePlugin) initialPCIHealth() map[string]*pciGroupHealth {
	groups := make(map[string]*pciGroupHealth, len(dpi.pciDevices))
	for _, device := range dpi.pciDevices {
		// Match the last function selected for each group by constructDPIdevices.
		groups[device.iommuGroup] = &pciGroupHealth{device: device}
	}
	for _, group := range groups {
		group.health = dpi.pciDeviceHealth(group.device)
	}
	for _, dev := range dpi.devs {
		dev.Health = groups[dev.ID].health
	}
	return groups
}

func (dpi *PCIDevicePlugin) ListAndWatch(request *pluginapi.Empty, stream pluginapi.DevicePlugin_ListAndWatchServer) error {
	dpi.seedHealth.Do(func() {
		dpi.groupHealth = dpi.initialPCIHealth()
		close(dpi.healthReady)
	})
	return dpi.DevicePluginBase.ListAndWatch(request, stream)
}

func (dpi *PCIDevicePlugin) healthCheck(rescan <-chan time.Time) error {
	logger := log.DefaultLogger()
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("failed to create PCI device watcher: %w", err)
	}
	defer watcher.Close()

	// A directory watch survives deletion and recreation of a VFIO group file.
	devicePath := filepath.Join(dpi.deviceRoot, dpi.devicePath)
	if err := watcher.Add(devicePath); err != nil {
		return fmt.Errorf("failed to watch VFIO device directory: %w", err)
	}
	if err := watcher.Add(filepath.Dir(dpi.socketPath)); err != nil {
		return fmt.Errorf("failed to watch device-plugin socket directory: %w", err)
	}
	if _, err := os.Stat(dpi.socketPath); err != nil {
		return fmt.Errorf("failed to stat device-plugin socket: %w", err)
	}

	updateHealth := func(group *pciGroupHealth) {
		health := dpi.pciDeviceHealth(group.device)
		if health == group.health {
			return
		}
		group.health = health
		select {
		case dpi.health <- deviceHealth{DevId: group.device.iommuGroup, Health: health}:
			logger.Infof("VFIO group %s for %s is %s", group.device.iommuGroup, dpi.resourceName, health)
		case <-dpi.stop:
		case <-dpi.done:
		}
	}
	var groups map[string]*pciGroupHealth
	ready := dpi.healthReady
	for {
		select {
		case <-dpi.stop:
			return nil
		case <-dpi.done:
			return nil
		case <-ready:
			ready = nil
			groups = dpi.groupHealth
			// Cover changes between adding the watch and opening the stream.
			for _, group := range groups {
				updateHealth(group)
			}
		case <-rescan:
			// Binding can change without a file event when another function
			// keeps the group open.
			for _, group := range groups {
				updateHealth(group)
			}
		case err, open := <-watcher.Errors:
			if !open {
				return nil
			}
			logger.Reason(err).Errorf("Error watching PCI devices and device plugin directory")
		case event, open := <-watcher.Events:
			if !open {
				return nil
			}
			if event.Has(fsnotify.Remove|fsnotify.Rename) && (event.Name == dpi.socketPath || event.Name == devicePath) {
				return nil
			}
			if filepath.Dir(event.Name) == devicePath && event.Has(fsnotify.Create|fsnotify.Remove|fsnotify.Rename) {
				if group := groups[filepath.Base(event.Name)]; group != nil {
					updateHealth(group)
				}
			}
		}
	}
}

// A VFIO group number can be reused. Confirm the file still belongs to the
// discovered PCI function before restoring the existing kubelet device ID.
func (dpi *PCIDevicePlugin) pciDeviceHealth(device *PCIDevice) string {
	info, err := os.Stat(filepath.Join(dpi.deviceRoot, dpi.devicePath, device.iommuGroup))
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return pluginapi.Unhealthy
	}
	sysfs := filepath.Join(dpi.deviceRoot, pciBasePath)
	probe := &DeviceUtilsHandler{}
	id, err := probe.GetDevicePCIID(sysfs, device.pciAddress)
	if err != nil || id != device.pciID {
		return pluginapi.Unhealthy
	}
	driver, err := os.Readlink(filepath.Join(sysfs, device.pciAddress, "driver"))
	if err != nil || filepath.Base(driver) != device.driver {
		return pluginapi.Unhealthy
	}
	if device.driver == "nvidia" && (probe.IsPhysicalFunction(sysfs, device.pciAddress) || !probe.HasVGPUProfile(sysfs, device.pciAddress)) {
		return pluginapi.Unhealthy
	}
	group, err := probe.GetDeviceIOMMUGroup(sysfs, device.pciAddress)
	if err != nil || group != device.iommuGroup {
		return pluginapi.Unhealthy
	}
	return pluginapi.Healthy
}

func discoverPermittedHostPCIDevices(supportedPCIDeviceMap map[string]string) map[string][]*PCIDevice {
	pciDevicesMap := make(map[string][]*PCIDevice)
	err := filepath.Walk(pciBasePath, func(path string, info os.FileInfo, err error) error {
		if info.IsDir() {
			return nil
		}
		pciID, err := handler.GetDevicePCIID(pciBasePath, info.Name())
		if err != nil {
			log.DefaultLogger().Reason(err).Errorf("failed get vendor:device ID for device: %s", info.Name())
			return nil
		}
		if resourceName, supported := supportedPCIDeviceMap[pciID]; supported {
			// check device driver
			driver, err := handler.GetDeviceDriver(pciBasePath, info.Name())
			if err != nil {
				log.DefaultLogger().Reason(err).Errorf("failed to get driver for device: %s", info.Name())
				return nil
			}

			// For devices without vfio-pci driver, check if they're NVIDIA vGPU VFs
			if driver != "vfio-pci" {
				if !shouldPermitNonVFIOPCI(driver, pciBasePath, info.Name(), pciID) {
					log.DefaultLogger().V(9).Infof("Not supported driver %s, pci %s", driver, pciID)
					return nil
				}
			}

			pcidev := &PCIDevice{
				pciID:      pciID,
				pciAddress: info.Name(),
			}
			iommuGroup, err := handler.GetDeviceIOMMUGroup(pciBasePath, info.Name())
			if err != nil {
				return nil
			}
			pcidev.iommuGroup = iommuGroup
			pcidev.driver = driver
			pcidev.numaNode = handler.GetDeviceNumaNode(pciBasePath, info.Name())
			pciDevicesMap[resourceName] = append(pciDevicesMap[resourceName], pcidev)
		} else {
			log.DefaultLogger().V(9).Infof("Not supported %s", pciID)
		}
		return nil
	},
	)
	if err != nil {
		log.DefaultLogger().Reason(err).Errorf("failed to discover host devices")
	}
	return pciDevicesMap
}

func shouldPermitNonVFIOPCI(driver, pciBasePath, pciAddress, pciID string) bool {
	return shouldPermitNvidia(driver, pciBasePath, pciAddress, pciID)
}
