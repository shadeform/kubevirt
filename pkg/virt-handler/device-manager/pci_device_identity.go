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
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"kubevirt.io/kubevirt/pkg/util"
	pluginapi "kubevirt.io/kubevirt/pkg/virt-handler/device-manager/deviceplugin/v1beta1"
)

type pciDeviceIdentity struct {
	Address string           `json:"address"`
	PCIID   string           `json:"pciID"`
	Driver  string           `json:"driver"`
	Members []pciGroupMember `json:"members"`
	NUMA    int              `json:"numa"`
}

type pciGroupMember struct {
	Address string `json:"address"`
	PCIID   string `json:"pciID"`
}

type pciDeviceIdentities struct {
	BootID  string                       `json:"bootID"`
	Devices map[string]pciDeviceIdentity `json:"devices"`
}

func pciDeviceIdentityFile(resourceName string) string {
	name := base64.RawURLEncoding.EncodeToString([]byte(resourceName))
	// The kubelet owns and clears its device-plugins directory at startup.
	return filepath.Join(util.KubeletRoot, "kubevirt-pci-device-ids", name+".json")
}

func (dpi *PCIDevicePlugin) initializeDevices() error {
	if dpi.identities == nil {
		identities, err := dpi.loadIdentities()
		if err != nil {
			return err
		}
		dpi.identities = identities
	}

	dpi.devs = make([]*pluginapi.Device, 0, len(dpi.identities))
	for id, identity := range dpi.identities {
		device := &pluginapi.Device{ID: id, Health: pluginapi.Unhealthy}
		if identity.NUMA >= 0 {
			device.Topology = &pluginapi.TopologyInfo{
				Nodes: []*pluginapi.NUMANode{{ID: int64(identity.NUMA)}},
			}
		}
		dpi.devs = append(dpi.devs, device)
	}
	slices.SortFunc(dpi.devs, func(a, b *pluginapi.Device) int { return strings.Compare(a.ID, b.ID) })
	return nil
}

func readPCIBootID(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, "/proc/sys/kernel/random/boot_id"))
	if err != nil {
		return "", fmt.Errorf("read host boot ID: %w", err)
	}
	bootID := strings.TrimSpace(string(data))
	if bootID == "" {
		return "", fmt.Errorf("host boot ID is empty")
	}
	return bootID, nil
}

func readPCIIdentities(path string) (pciDeviceIdentities, error) {
	var stored pciDeviceIdentities
	data, err := os.ReadFile(path)
	if err != nil {
		return stored, err
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return stored, fmt.Errorf("decode PCI device identities: %w", err)
	}
	if stored.BootID == "" || len(stored.Devices) == 0 {
		return stored, fmt.Errorf("incomplete PCI device identity checkpoint")
	}
	return stored, nil
}

func checkpointHasPermittedPCIDevices(path, root string, permittedIDs map[string]struct{}) bool {
	stored, err := readPCIIdentities(path)
	if err != nil {
		return false
	}
	bootID, err := readPCIBootID(root)
	if err != nil || bootID != stored.BootID {
		return false
	}
	for _, identity := range stored.Devices {
		if _, permitted := permittedIDs[identity.PCIID]; permitted {
			return true
		}
	}
	return false
}

func (dpi *PCIDevicePlugin) loadIdentities() (map[string]pciDeviceIdentity, error) {
	bootID, err := readPCIBootID(dpi.deviceRoot)
	if err != nil {
		return nil, err
	}
	stored, err := readPCIIdentities(dpi.identityFile)
	switch {
	case err == nil && stored.BootID == bootID:
		if err := dpi.addDiscoveredIdentities(stored); err != nil {
			return nil, err
		}
		allowed := make(map[string]pciDeviceIdentity, len(stored.Devices))
		for id, device := range stored.Devices {
			if _, ok := dpi.permittedIDs[device.PCIID]; ok || dpi.permittedIDs == nil {
				allowed[id] = device
			}
		}
		return allowed, nil
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return nil, fmt.Errorf("read PCI device identities: %w", err)
	}

	devices := make(map[string]pciDeviceIdentity, len(dpi.discovered))
	for _, device := range dpi.discovered {
		identity, err := dpi.capturePCIIdentity(device)
		if err != nil {
			return nil, err
		}
		devices[device.iommuGroup] = identity
	}
	if len(devices) == 0 {
		return devices, nil
	}

	// Preserve the original kubelet IDs across virt-handler restarts on this
	// boot. Introducing a second ID could make an assigned GPU allocatable.
	if err := writePCIIdentities(dpi.identityFile, pciDeviceIdentities{BootID: bootID, Devices: devices}); err != nil {
		return nil, fmt.Errorf("save PCI device identities: %w", err)
	}
	return devices, nil
}

func (dpi *PCIDevicePlugin) capturePCIIdentity(device *PCIDevice) (pciDeviceIdentity, error) {
	sysfs := filepath.Join(dpi.deviceRoot, pciDevicePath)
	probe := &DeviceUtilsHandler{}
	if err := verifyPCIGroup(probe, sysfs, device.pciAddress, device.iommuGroup); err != nil {
		return pciDeviceIdentity{}, err
	}
	members, err := groupMembers(sysfs, device.pciAddress)
	if err != nil {
		return pciDeviceIdentity{}, fmt.Errorf("capture IOMMU group members for %s: %w", device.pciAddress, err)
	}
	if err := verifyPCIGroup(probe, sysfs, device.pciAddress, device.iommuGroup); err != nil {
		return pciDeviceIdentity{}, err
	}
	if !slices.Contains(members, pciGroupMember{Address: device.pciAddress, PCIID: device.pciID}) {
		return pciDeviceIdentity{}, fmt.Errorf("PCI function %s changed identity after discovery", device.pciAddress)
	}
	return pciDeviceIdentity{Address: device.pciAddress, PCIID: device.pciID, Driver: device.driver, Members: members, NUMA: device.numaNode}, nil
}

// Previously unknown devices can be added as long as the known functions are
// accounted for. A missing function might have re-enumerated at a different
// address, so don't give an unknown function a second ID in that case.
func (dpi *PCIDevicePlugin) addDiscoveredIdentities(stored pciDeviceIdentities) error {
	knownAddresses := make(map[string]struct{}, len(stored.Devices))
	for _, device := range stored.Devices {
		for _, member := range device.Members {
			knownAddresses[member.Address] = struct{}{}
		}
	}
	var added []*PCIDevice
	for _, device := range dpi.discovered {
		_, alreadyKnown := knownAddresses[device.pciAddress]
		_, idInUse := stored.Devices[device.iommuGroup]
		if !alreadyKnown && !idInUse {
			added = append(added, device)
		}
	}
	if len(added) == 0 {
		return nil
	}
	for _, device := range stored.Devices {
		if _, err := dpi.observePCIIdentity(device); err != nil {
			return nil
		}
	}
	for _, device := range added {
		identity, err := dpi.capturePCIIdentity(device)
		if err != nil {
			return err
		}
		stored.Devices[device.iommuGroup] = identity
	}
	return writePCIIdentities(dpi.identityFile, stored)
}

func writePCIIdentities(path string, identities pciDeviceIdentities) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".pci-identities-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	encodeErr := json.NewEncoder(file).Encode(identities)
	if err := errors.Join(encodeErr, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

type pciDeviceObservation struct {
	group string
	file  os.FileInfo
}

// observePCIIdentity resolves the current group without waking an idle GPU.
// Only the originally registered function and unchanged group membership
// may be reused, even if Linux assigns the group a different number.
func (dpi *PCIDevicePlugin) observePCIIdentity(identity pciDeviceIdentity) (pciDeviceObservation, error) {
	sysfs := filepath.Join(dpi.deviceRoot, pciDevicePath)
	probe := &DeviceUtilsHandler{}
	id, err := probe.GetDevicePCIID(sysfs, identity.Address)
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if id != identity.PCIID {
		return pciDeviceObservation{}, fmt.Errorf("PCI device ID changed from %s to %s", identity.PCIID, id)
	}
	driver, err := probe.GetDeviceDriver(sysfs, identity.Address)
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if driver != identity.Driver {
		return pciDeviceObservation{}, fmt.Errorf("PCI driver changed from %s to %s", identity.Driver, driver)
	}
	group, err := probe.GetDeviceIOMMUGroup(sysfs, identity.Address)
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if _, err := strconv.ParseUint(group, 10, 32); err != nil {
		return pciDeviceObservation{}, fmt.Errorf("invalid IOMMU group %q", group)
	}
	members, err := groupMembers(sysfs, identity.Address)
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if !slices.Equal(members, identity.Members) {
		return pciDeviceObservation{}, fmt.Errorf("IOMMU group membership changed")
	}
	info, err := os.Stat(filepath.Join(dpi.deviceRoot, dpi.devicePath, group))
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if info.Mode()&os.ModeCharDevice == 0 {
		return pciDeviceObservation{}, fmt.Errorf("VFIO group %s is not a character device", group)
	}
	// Do not combine group membership and file observations across a concurrent
	// re-enumeration.
	if err := verifyPCIGroup(probe, sysfs, identity.Address, group); err != nil {
		return pciDeviceObservation{}, err
	}
	return pciDeviceObservation{group: group, file: info}, nil
}

func (dpi *PCIDevicePlugin) verifiedPCIObservation(identity pciDeviceIdentity) (pciDeviceObservation, error) {
	before, err := dpi.observePCIIdentity(identity)
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if err := dpi.verifyPCIConfig(identity); err != nil {
		return pciDeviceObservation{}, err
	}
	after, err := dpi.observePCIIdentity(identity)
	if err != nil {
		return pciDeviceObservation{}, err
	}
	if before.group != after.group || !os.SameFile(before.file, after.file) {
		return pciDeviceObservation{}, fmt.Errorf("PCI device changed during verification")
	}
	return after, nil
}

// Reading config space can wake an idling VFIO device. Use it before
// advertising a recovered function and before allocating, not on every poll.
func (dpi *PCIDevicePlugin) verifyPCIConfig(identity pciDeviceIdentity) error {
	file, err := os.Open(filepath.Join(dpi.deviceRoot, pciDevicePath, identity.Address, "config"))
	if err != nil {
		return err
	}
	defer file.Close()

	var header [4]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return err
	}
	vendor, device := binary.LittleEndian.Uint16(header[:2]), binary.LittleEndian.Uint16(header[2:])
	if id := fmt.Sprintf("%04x:%04x", vendor, device); id != identity.PCIID {
		return fmt.Errorf("PCI config ID %s differs from registered ID %s", id, identity.PCIID)
	}
	return nil
}

func verifyPCIGroup(probe *DeviceUtilsHandler, sysfs, address, expected string) error {
	group, err := probe.GetDeviceIOMMUGroup(sysfs, address)
	if err != nil {
		return err
	}
	if group != expected {
		return fmt.Errorf("PCI function %s moved from IOMMU group %s to %s during discovery", address, expected, group)
	}
	return nil
}

func groupMembers(sysfs, address string) ([]pciGroupMember, error) {
	entries, err := os.ReadDir(filepath.Join(sysfs, address, "iommu_group", "devices"))
	if err != nil {
		return nil, err
	}
	members := make([]pciGroupMember, 0, len(entries))
	probe := &DeviceUtilsHandler{}
	found := false
	for _, entry := range entries {
		member := entry.Name()
		id, err := probe.GetDevicePCIID(sysfs, member)
		if err != nil {
			return nil, fmt.Errorf("read PCI identity of IOMMU group member %s: %w", member, err)
		}
		found = found || member == address
		members = append(members, pciGroupMember{Address: member, PCIID: id})
	}
	if !found {
		return nil, fmt.Errorf("IOMMU group is missing PCI function %s", address)
	}
	return members, nil
}
