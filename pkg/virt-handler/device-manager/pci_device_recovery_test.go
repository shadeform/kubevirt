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
	"os"
	"path/filepath"
	"testing"
	"time"

	pluginapi "kubevirt.io/kubevirt/pkg/virt-handler/device-manager/deviceplugin/v1beta1"
)

const recoveryPCIAddress = "0000:73:00.0"

func TestPCIHealthRecoversSameAndRenumberedGroup(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	if len(dpi.devs) != 1 || dpi.devs[0].ID != "17" || dpi.devs[0].Topology.Nodes[0].ID != 1 {
		t.Fatalf("unexpected registered device: %+v", dpi.devs)
	}
	stop := make(chan struct{})
	dpi.stop = stop
	stream := &pciTestStream{snapshots: make(chan []deviceHealth, 8)}
	watchDone, streamDone := make(chan error, 1), make(chan error, 1)
	go func() { watchDone <- dpi.healthCheck() }()
	go func() { streamDone <- dpi.ListAndWatch(&pluginapi.Empty{}, stream) }()
	t.Cleanup(func() {
		close(stop)
		for _, result := range []<-chan error{watchDone, streamDone} {
			select {
			case err := <-result:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(3 * time.Second):
				t.Error("PCI health watcher or ListAndWatch did not stop")
			}
		}
	})
	expectPCIHealth(t, stream, "17", pluginapi.Unhealthy)
	expectPCIHealth(t, stream, "17", pluginapi.Healthy)

	removePCIGroupFile(t, dpi, "17")
	expectPCIHealth(t, stream, "17", pluginapi.Unhealthy)
	exposePCIGroupFile(t, dpi, "17")
	expectPCIHealth(t, stream, "17", pluginapi.Healthy)

	removePCIGroupFile(t, dpi, "17")
	expectPCIHealth(t, stream, "17", pluginapi.Unhealthy)
	setPCIGroup(t, dpi, "105", recoveryPCIAddress)
	exposePCIGroupFile(t, dpi, "105")
	expectPCIHealth(t, stream, "17", pluginapi.Healthy)
	expectPCIAllocation(t, dpi, "17", "105")

	if err := os.RemoveAll(filepath.Join(dpi.deviceRoot, dpi.devicePath)); err != nil {
		t.Fatal(err)
	}
	expectPCIHealth(t, stream, "17", pluginapi.Unhealthy)
	exposePCIGroupFile(t, dpi, "105")
	expectPCIHealth(t, stream, "17", pluginapi.Healthy)
	if _, err := dpi.Allocate(context.Background(), pciRequest("105")); err == nil {
		t.Fatal("rediscovery exposed a second kubelet allocation ID")
	}
}

func TestPCIAllocationRejectsIdentityAndIsolationDrift(t *testing.T) {
	tests := map[string]func(*testing.T, *PCIDevicePlugin){
		"device replaced with placeholder": func(t *testing.T, dpi *PCIDevicePlugin) {
			writeRecoveryFile(t, filepath.Join(pciFixturePath(dpi), "uevent"), []byte("PCI_ID=1000:02B2\n"))
		},
		"unreadable live PCI header": func(t *testing.T, dpi *PCIDevicePlugin) {
			writeRecoveryFile(t, filepath.Join(pciFixturePath(dpi), "config"), []byte{0xff, 0xff, 0xff, 0xff})
		},
		"unexpected group member": func(t *testing.T, dpi *PCIDevicePlugin) {
			setPCIGroup(t, dpi, "17", recoveryPCIAddress, "0000:73:00.1")
		},
		"VFIO driver binding changed": func(t *testing.T, dpi *PCIDevicePlugin) {
			driverPath := filepath.Join(pciFixturePath(dpi), "driver")
			if err := os.Remove(driverPath); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("/drivers/nouveau", driverPath); err != nil {
				t.Fatal(err)
			}
		},
		"VFIO node missing": func(t *testing.T, dpi *PCIDevicePlugin) {
			removePCIGroupFile(t, dpi, "17")
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			dpi := newRecoveryPlugin(t)
			change(t, dpi)
			if _, err := dpi.Allocate(context.Background(), pciRequest("17")); err == nil {
				t.Fatal("allocated an unavailable or re-identified device")
			}
		})
	}
}

func TestPCIRegistrationRetainsIDsAcrossVirtHandlerRestart(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	removePCIGroupFile(t, dpi, "17")
	setPCIGroup(t, dpi, "105", recoveryPCIAddress)

	restarted := NewPCIDevicePlugin(nil, dpi.resourceName)
	restarted.deviceRoot, restarted.identityFile = dpi.deviceRoot, dpi.identityFile
	if err := restarted.initializeDevices(); err != nil {
		t.Fatal(err)
	}
	if len(restarted.devs) != 1 || restarted.devs[0].ID != "17" || restarted.devs[0].Health != pluginapi.Unhealthy {
		t.Fatalf("unexpected recovered registration: %+v", restarted.devs)
	}
	if _, err := restarted.Allocate(context.Background(), pciRequest("17")); err == nil {
		t.Fatal("allocated a saved identity before its VFIO file returned")
	}
	exposePCIGroupFile(t, dpi, "105")
	expectPCIAllocation(t, restarted, "17", "105")
}

func TestPCIRegistrationPreservesInitialIDsOnNewBoot(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	writeRecoveryFile(t, filepath.Join(dpi.deviceRoot, "/proc/sys/kernel/random/boot_id"), []byte("second-boot\n"))
	removePCIGroupFile(t, dpi, "17")
	setPCIGroup(t, dpi, "105", recoveryPCIAddress)
	exposePCIGroupFile(t, dpi, "105")

	restarted := NewPCIDevicePlugin([]*PCIDevice{{pciAddress: recoveryPCIAddress, pciID: "10de:2bb5", driver: "vfio-pci", iommuGroup: "105", numaNode: 1}}, dpi.resourceName)
	restarted.deviceRoot, restarted.identityFile = dpi.deviceRoot, dpi.identityFile
	if err := restarted.initializeDevices(); err != nil {
		t.Fatal(err)
	}
	if len(restarted.devs) != 1 || restarted.devs[0].ID != "105" {
		t.Fatalf("unexpected registration on a new host boot: %+v", restarted.devs)
	}
	expectPCIAllocation(t, restarted, "105", "105")
}

func TestPCIRestartDoesNotRestoreRevokedSelector(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	restarted := NewPCIDevicePlugin(nil, dpi.resourceName)
	restarted.deviceRoot, restarted.identityFile = dpi.deviceRoot, dpi.identityFile
	restarted.permittedIDs = map[string]struct{}{"10de:ffff": {}}
	if checkpointHasPermittedPCIDevices(dpi.identityFile, dpi.deviceRoot, restarted.permittedIDs) {
		t.Fatal("checkpoint would keep the plugin for a revoked selector running")
	}
	if !checkpointHasPermittedPCIDevices(dpi.identityFile, dpi.deviceRoot, map[string]struct{}{"10de:2bb5": {}}) {
		t.Fatal("checkpoint did not preserve a permitted selector")
	}
	if err := restarted.initializeDevices(); err != nil {
		t.Fatal(err)
	}
	if len(restarted.devs) != 0 {
		t.Fatalf("advertised a saved identity whose selector is no longer permitted: %+v", restarted.devs)
	}
}

func TestPCIRestartDoesNotAssignMissingFunctionIDToAnotherAddress(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	removePCIGroupFile(t, dpi, "17")
	if err := os.Remove(filepath.Join(pciFixturePath(dpi), "uevent")); err != nil {
		t.Fatal(err)
	}
	discovered := []*PCIDevice{{pciAddress: "0000:74:00.0", pciID: "10de:2bb5", driver: "vfio-pci", iommuGroup: "20", numaNode: 1}}
	restarted := NewPCIDevicePlugin(discovered, dpi.resourceName)
	restarted.deviceRoot, restarted.identityFile = dpi.deviceRoot, dpi.identityFile
	if err := restarted.initializeDevices(); err != nil {
		t.Fatal(err)
	}
	if len(restarted.devs) != 1 || restarted.devs[0].ID != "17" {
		t.Fatalf("advertised an unknown address while an original address is missing: %+v", restarted.devs)
	}
}

func TestPCIRegistrationDoesNotPersistAPlaceholder(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	if err := os.Remove(dpi.identityFile); err != nil {
		t.Fatal(err)
	}
	writeRecoveryFile(t, filepath.Join(pciFixturePath(dpi), "uevent"), []byte("PCI_ID=1000:02B2\n"))
	dpi.identities = nil
	if err := dpi.initializeDevices(); err == nil {
		t.Fatal("registered a PCI function that turned into a placeholder after discovery")
	}
	if _, err := os.Stat(dpi.identityFile); !os.IsNotExist(err) {
		t.Fatalf("unexpected checkpoint after incomplete registration: %v", err)
	}
}

func TestPCIRegistrationRejectsAGroupChangedAfterDiscovery(t *testing.T) {
	dpi := newRecoveryPlugin(t)
	if err := os.Remove(dpi.identityFile); err != nil {
		t.Fatal(err)
	}
	dpi.identities = nil
	setPCIGroup(t, dpi, "105", recoveryPCIAddress)
	if err := dpi.initializeDevices(); err == nil {
		t.Fatal("registered an IOMMU group from stale discovery")
	}
	if _, err := os.Stat(dpi.identityFile); !os.IsNotExist(err) {
		t.Fatalf("unexpected checkpoint after incomplete registration: %v", err)
	}
}

type pciTestStream struct {
	pluginapi.DevicePlugin_ListAndWatchServer
	snapshots chan []deviceHealth
}

func (s *pciTestStream) Send(response *pluginapi.ListAndWatchResponse) error {
	snapshot := make([]deviceHealth, 0, len(response.Devices))
	for _, device := range response.Devices {
		snapshot = append(snapshot, deviceHealth{DevId: device.ID, Health: device.Health})
	}
	s.snapshots <- snapshot
	return nil
}

func expectPCIHealth(t *testing.T, stream *pciTestStream, id, health string) {
	t.Helper()
	select {
	case devices := <-stream.snapshots:
		if len(devices) != 1 || devices[0].DevId != id || devices[0].Health != health {
			t.Fatalf("expected just %s %s, got %+v", id, health, devices)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("did not observe %s %s", id, health)
	}
}

func expectPCIAllocation(t *testing.T, dpi *PCIDevicePlugin, id, group string) {
	t.Helper()
	response, err := dpi.Allocate(context.Background(), pciRequest(id))
	if err != nil {
		t.Fatal(err)
	}
	if len(response.ContainerResponses) != 1 {
		t.Fatalf("unexpected Allocate response: %+v", response)
	}
	container := response.ContainerResponses[0]
	if len(container.Devices) != 2 || container.Devices[1].HostPath != filepath.Join(vfioDevicePath, group) {
		t.Fatalf("allocation did not use VFIO group %s: %+v", group, container.Devices)
	}
	for _, address := range container.Envs {
		if address == recoveryPCIAddress {
			return
		}
	}
	t.Fatalf("allocation changed the PCI address: %+v", container.Envs)
}

func pciRequest(id string) *pluginapi.AllocateRequest {
	return &pluginapi.AllocateRequest{ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{id}}}}
}

type pciFixtureTest interface {
	Helper()
	TempDir() string
	Fatal(...any)
}

func newRecoveryPlugin(t pciFixtureTest) *PCIDevicePlugin {
	t.Helper()
	root := t.TempDir()
	dpi := NewPCIDevicePlugin([]*PCIDevice{{pciAddress: recoveryPCIAddress, pciID: "10de:2bb5", driver: "vfio-pci", iommuGroup: "17", numaNode: 1}}, "test.example.com/gpu")
	dpi.deviceRoot = root
	dpi.identityFile = filepath.Join(root, "kubelet", "pci-identities.json")
	dpi.socketPath = filepath.Join(root, "device-plugins", "plugin.sock")
	writeRecoveryFile(t, dpi.socketPath, nil)
	writeRecoveryFile(t, filepath.Join(root, "/proc/sys/kernel/random/boot_id"), []byte("first-boot\n"))
	writeRecoveryFile(t, filepath.Join(pciFixturePath(dpi), "uevent"), []byte("PCI_ID=10DE:2BB5\n"))
	writeRecoveryFile(t, filepath.Join(pciFixturePath(dpi), "config"), []byte{0xde, 0x10, 0xb5, 0x2b})
	if err := os.Symlink("/drivers/vfio-pci", filepath.Join(pciFixturePath(dpi), "driver")); err != nil {
		t.Fatal(err)
	}
	setPCIGroup(t, dpi, "17", recoveryPCIAddress)
	exposePCIGroupFile(t, dpi, "17")
	if err := dpi.initializeDevices(); err != nil {
		t.Fatal(err)
	}
	return dpi
}

func pciFixturePath(dpi *PCIDevicePlugin) string {
	return filepath.Join(dpi.deviceRoot, pciDevicePath, recoveryPCIAddress)
}

func setPCIGroup(t pciFixtureTest, dpi *PCIDevicePlugin, group string, members ...string) {
	t.Helper()
	target := filepath.Join(dpi.deviceRoot, "/sys/kernel/iommu_groups", group)
	for _, member := range members {
		writeRecoveryFile(t, filepath.Join(target, "devices", member), nil)
	}
	link := filepath.Join(pciFixturePath(dpi), "iommu_group")
	if err := os.Remove(link); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}

func exposePCIGroupFile(t pciFixtureTest, dpi *PCIDevicePlugin, group string) {
	t.Helper()
	dir := filepath.Join(dpi.deviceRoot, dpi.devicePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	// A character device is sufficient for the path check. No real PCI devices
	// are touched by the fixture.
	if err := os.Symlink("/dev/null", filepath.Join(dir, group)); err != nil {
		t.Fatal(err)
	}
}

func removePCIGroupFile(t pciFixtureTest, dpi *PCIDevicePlugin, group string) {
	t.Helper()
	if err := os.Remove(filepath.Join(dpi.deviceRoot, dpi.devicePath, group)); err != nil {
		t.Fatal(err)
	}
}

func writeRecoveryFile(t pciFixtureTest, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}
