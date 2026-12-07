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

	"github.com/fsnotify/fsnotify"
	"google.golang.org/grpc"

	v1 "kubevirt.io/api/core/v1"
	"kubevirt.io/client-go/log"

	"kubevirt.io/kubevirt/pkg/util"
	pluginapi "kubevirt.io/kubevirt/pkg/virt-handler/device-manager/deviceplugin/v1beta1"
)

const (
	vfioDevicePath = "/dev/vfio/"
	vfioMount      = "/dev/vfio/vfio"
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
}

func (dpi *PCIDevicePlugin) Start(stop <-chan struct{}) (err error) {
	logger := log.DefaultLogger()
	dpi.stop = stop
	dpi.done = make(chan struct{})
	dpi.deregistered = make(chan struct{})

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
		errChan <- dpi.healthCheck()
	}()

	dpi.setInitialized(true)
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

func (dpi *PCIDevicePlugin) healthCheck() error {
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

	stop, done := dpi.stop, dpi.done
	updateHealth := func(path string, device *PCIDevice) {
		health := pluginapi.Unhealthy
		if dpi.isOriginalVFIODevice(path, device) {
			health = pluginapi.Healthy
		}
		select {
		case dpi.health <- deviceHealth{DevId: device.iommuGroup, Health: health}:
			logger.Infof("VFIO group %s for %s is %s", device.iommuGroup, dpi.resourceName, health)
		case <-stop:
		case <-done:
		}
	}

	monitoredDevices := make(map[string]*PCIDevice, len(dpi.pciDevices))
	for _, device := range dpi.pciDevices {
		path := filepath.Join(devicePath, device.iommuGroup)
		monitoredDevices[path] = device
		updateHealth(path, device)
	}

	for {
		select {
		case <-stop:
			return nil
		case <-done:
			return nil
		case err := <-watcher.Errors:
			logger.Reason(err).Errorf("error watching devices and device plugin directory")
		case event := <-watcher.Events:
			if event.Has(fsnotify.Remove|fsnotify.Rename) && (event.Name == dpi.socketPath || event.Name == devicePath) {
				return nil
			}
			if device, exists := monitoredDevices[event.Name]; exists && event.Has(fsnotify.Create|fsnotify.Remove|fsnotify.Rename) {
				updateHealth(event.Name, device)
			}
		}
	}
}

// A VFIO group number can be reused. Confirm the file still belongs to the
// discovered PCI function before restoring the existing kubelet device ID.
func (dpi *PCIDevicePlugin) isOriginalVFIODevice(path string, device *PCIDevice) bool {
	info, err := os.Stat(path)
	if err != nil || info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	sysfs := filepath.Join(dpi.deviceRoot, pciBasePath)
	probe := &DeviceUtilsHandler{}
	group, err := probe.GetDeviceIOMMUGroup(sysfs, device.pciAddress)
	if err != nil || group != device.iommuGroup {
		return false
	}
	id, err := probe.GetDevicePCIID(sysfs, device.pciAddress)
	if err != nil || id != device.pciID {
		return false
	}
	driver, err := probe.GetDeviceDriver(sysfs, device.pciAddress)
	return err == nil && driver == device.driver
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
