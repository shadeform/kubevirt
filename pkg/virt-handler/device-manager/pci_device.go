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
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v1 "kubevirt.io/api/core/v1"
	"kubevirt.io/client-go/log"

	"kubevirt.io/kubevirt/pkg/util"
	pluginapi "kubevirt.io/kubevirt/pkg/virt-handler/device-manager/deviceplugin/v1beta1"
)

const (
	vfioDevicePath          = "/dev/vfio/"
	vfioMount               = "/dev/vfio/vfio"
	pciDevicePath           = "/sys/bus/pci/devices"
	pciHealthRescanInterval = 5 * time.Second
)

var (
	pciBasePath     = pciDevicePath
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
	discovered   []*PCIDevice
	permittedIDs map[string]struct{}
	identityFile string
	identities   map[string]pciDeviceIdentity
}

func (dpi *PCIDevicePlugin) Start(stop <-chan struct{}) error {
	// Registration can restart when kubelet replaces the plugin socket. Keep
	// the registration's gRPC server and channels isolated from previous runs.
	run := NewPCIDevicePlugin(dpi.discovered, dpi.resourceName)
	run.deviceRoot, run.devicePath, run.socketPath = dpi.deviceRoot, dpi.devicePath, dpi.socketPath
	run.identityFile = dpi.identityFile
	run.permittedIDs = dpi.permittedIDs
	defer dpi.setInitialized(false)
	return run.start(stop, func() { dpi.setInitialized(true) })
}

func (dpi *PCIDevicePlugin) start(stop <-chan struct{}, ready func()) (err error) {
	logger := log.DefaultLogger()
	dpi.stop = stop

	if err := dpi.initializeDevices(); err != nil {
		return err
	}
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

	ready()
	logger.Infof("%s device plugin started", dpi.resourceName)
	err = <-errChan

	return err
}

func NewPCIDevicePlugin(pciDevices []*PCIDevice, resourceName string) *PCIDevicePlugin {
	serverSock := SocketPath(strings.ReplaceAll(resourceName, "/", "-"))
	return &PCIDevicePlugin{
		DevicePluginBase: &DevicePluginBase{
			lock:         &sync.Mutex{},
			socketPath:   serverSock,
			devicePath:   vfioDevicePath,
			resourceName: resourceName,
			deviceRoot:   util.HostRootMount,
			health:       make(chan deviceHealth),
			done:         make(chan struct{}),
			deregistered: make(chan struct{}),
		},
		discovered:   pciDevices,
		identityFile: pciDeviceIdentityFile(resourceName),
	}
}

func (dpi *PCIDevicePlugin) Allocate(_ context.Context, r *pluginapi.AllocateRequest) (*pluginapi.AllocateResponse, error) {
	resourceNameEnvVar := util.ResourceNameToEnvVar(v1.PCIResourcePrefix, dpi.resourceName)
	response := &pluginapi.AllocateResponse{}

	for _, request := range r.ContainerRequests {
		container := &pluginapi.ContainerAllocateResponse{}
		addresses := make([]string, 0, len(request.DevicesIDs))
		for _, id := range request.DevicesIDs {
			identity, known := dpi.identities[id]
			if !known {
				return nil, status.Errorf(codes.InvalidArgument, "unknown PCI device ID %q for %s", id, dpi.resourceName)
			}
			observation, err := dpi.verifiedPCIObservation(identity)
			if err != nil {
				return nil, status.Errorf(codes.Unavailable, "PCI device %s is unavailable: %v", identity.Address, err)
			}
			addresses = append(addresses, identity.Address)
			container.Devices = append(container.Devices, formatVFIODeviceSpecs(observation.group)...)
			container.Devices = append(container.Devices, formatVFIOCdevDeviceSpecs(identity.Address)...)
		}
		container.Envs = map[string]string{resourceNameEnvVar: strings.Join(addresses, ",")}
		response.ContainerResponses = append(response.ContainerResponses, container)
	}
	return response, nil
}

func (dpi *PCIDevicePlugin) healthCheck() error {
	logger := log.DefaultLogger()
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("create PCI device watcher: %w", err)
	}
	defer watcher.Close()

	// The directory watch survives replacement of a group's device file.
	vfioDir := filepath.Join(dpi.deviceRoot, dpi.devicePath)
	vfioParent := filepath.Dir(vfioDir)
	if err := watcher.Add(vfioParent); err != nil {
		return fmt.Errorf("watch VFIO parent directory: %w", err)
	}
	if err := watcher.Add(filepath.Dir(dpi.socketPath)); err != nil {
		return fmt.Errorf("watch device-plugin socket directory: %w", err)
	}
	if _, err := os.Stat(dpi.socketPath); err != nil {
		return fmt.Errorf("stat device-plugin socket: %w", err)
	}

	healthy := make(map[string]pciDeviceObservation, len(dpi.identities))
	done := dpi.done
	refresh := func() bool {
		// Re-arm if the VFIO directory itself was removed and replaced.
		if err := watcher.Add(vfioDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			logger.Reason(err).Errorf("failed to watch VFIO directory")
		}
		for id, identity := range dpi.identities {
			previous, previouslyHealthy := healthy[id]
			observation, err := dpi.observePCIIdentity(identity)
			if err == nil && (!previouslyHealthy || observation.group != previous.group || !os.SameFile(observation.file, previous.file)) {
				observation, err = dpi.verifiedPCIObservation(identity)
			}
			health := pluginapi.Unhealthy
			if err == nil {
				if previouslyHealthy && previous.group != observation.group {
					logger.Infof("PCI device %s moved from IOMMU group %s to %s", identity.Address, previous.group, observation.group)
				}
				healthy[id] = observation
				health = pluginapi.Healthy
			} else {
				delete(healthy, id)
			}
			if (err == nil) == previouslyHealthy {
				continue
			}
			select {
			case dpi.health <- deviceHealth{DevId: id, Health: health}:
				logger.Infof("PCI device %s (%s) is %s", identity.Address, dpi.resourceName, health)
			case <-dpi.stop:
				return false
			case <-done:
				return false
			}
		}
		return true
	}

	ticker := time.NewTicker(pciHealthRescanInterval)
	defer ticker.Stop()
	if !refresh() {
		return nil
	}
	for {
		select {
		case <-dpi.stop:
			return nil
		case <-done:
			return nil
		case err, open := <-watcher.Errors:
			if !open {
				return nil
			}
			logger.Reason(err).Errorf("error watching PCI device paths")
		case event, open := <-watcher.Events:
			if !open || event.Name == dpi.socketPath && (event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename)) {
				return nil
			}
			if event.Name != vfioDir && filepath.Dir(event.Name) != vfioDir {
				continue
			}
		case <-ticker.C:
			// Cover missed notifications and binding changes outside /dev.
		}
		if !refresh() {
			return nil
		}
	}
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
