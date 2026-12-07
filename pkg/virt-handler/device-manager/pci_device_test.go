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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	k8sv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/tools/cache"

	v1 "kubevirt.io/api/core/v1"

	"kubevirt.io/kubevirt/pkg/testutils"
	"kubevirt.io/kubevirt/pkg/virt-config/featuregate"
	pluginapi "kubevirt.io/kubevirt/pkg/virt-handler/device-manager/deviceplugin/v1beta1"
)

const (
	fakeName       = "example.org/deadbeef"
	fakeID         = "dead:beef"
	fakeDriver     = "vfio-pci"
	fakeAddress    = "0000:00:00.0"
	fakeIommuGroup = "0"
	fakeNumaNode   = 0
)

var _ = Describe("PCI Device", func() {
	var fakePermittedHostDevices v1.PermittedHostDevices
	var fakeNodeStore cache.Store

	BeforeEach(func() {
		fakeNodeInformer, _ := testutils.NewFakeInformerFor(&k8sv1.Node{})
		fakeNodeStore = fakeNodeInformer.GetStore()
		By("making sure the environment has a PCI device at " + fakeAddress)
		_, err := os.Stat("/sys/bus/pci/devices/" + fakeAddress)
		if errors.Is(err, os.ErrNotExist) {
			Skip("No PCI device found at " + fakeAddress + ", can't run PCI tests") //nolint:forbidigo
		}

		By("mocking PCI functions to simulate a vfio-pci device at " + fakeAddress)
		mockPCI := NewMockDeviceHandler(gomock.NewController(GinkgoT()))
		oldHandler := handler
		handler = mockPCI
		DeferCleanup(func() {
			handler = oldHandler
		})
		// Force pre-defined returned values and ensure the function only get called exacly once each on 0000:00:00.0
		mockPCI.EXPECT().GetDeviceIOMMUGroup(pciBasePath, fakeAddress).Return(fakeIommuGroup, nil).Times(1)
		mockPCI.EXPECT().GetDeviceDriver(pciBasePath, fakeAddress).Return(fakeDriver, nil).Times(1)
		mockPCI.EXPECT().GetDeviceNumaNode(pciBasePath, fakeAddress).Return(fakeNumaNode).Times(1)
		mockPCI.EXPECT().GetDevicePCIID(pciBasePath, fakeAddress).Return(fakeID, nil).Times(1)
		// Allow the regular functions to be called for all the other devices, they're harmless.
		// Just force the driver to NOT vfio-pci to ensure they all get ignored.
		mockPCI.EXPECT().GetDeviceIOMMUGroup(pciBasePath, gomock.Any()).AnyTimes()
		mockPCI.EXPECT().GetDeviceDriver(pciBasePath, gomock.Any()).Return("definitely-not-vfio-pci", nil).AnyTimes()
		mockPCI.EXPECT().GetDeviceNumaNode(pciBasePath, gomock.Any()).AnyTimes()
		mockPCI.EXPECT().GetDevicePCIID(pciBasePath, gomock.Any()).AnyTimes()

		By("creating a list of fake device using the yaml decoder")
		fakePermittedHostDevicesConfig := `
pciHostDevices:
- pciVendorSelector: "` + fakeID + `"
  resourceName: "` + fakeName + `"
`
		err = yaml.NewYAMLOrJSONDecoder(strings.NewReader(fakePermittedHostDevicesConfig), 1024).Decode(&fakePermittedHostDevices)
		Expect(err).ToNot(HaveOccurred())
		Expect(fakePermittedHostDevices.PciHostDevices).To(HaveLen(1))
		Expect(fakePermittedHostDevices.PciHostDevices[0].PCIVendorSelector).To(Equal(fakeID))
		Expect(fakePermittedHostDevices.PciHostDevices[0].ResourceName).To(Equal(fakeName))
	})

	It("Should parse the permitted devices and find 1 matching PCI device", func() {
		supportedPCIDeviceMap := make(map[string]string)
		for _, pciDev := range fakePermittedHostDevices.PciHostDevices {
			// do not add a device plugin for this resource if it's being provided via an external device plugin
			if !pciDev.ExternalResourceProvider {
				supportedPCIDeviceMap[pciDev.PCIVendorSelector] = pciDev.ResourceName
			}
		}
		// discoverPermittedHostPCIDevices() will walk real PCI devices wherever the tests are running
		// It's assumed here that it will find a PCI device at 0000:00:00.0
		devices := discoverPermittedHostPCIDevices(supportedPCIDeviceMap)
		Expect(devices).To(HaveLen(1), "only one PCI device is expected to be found")
		Expect(devices[fakeName]).To(HaveLen(1), "only one PCI device is expected to be found")
		Expect(devices[fakeName][0].pciID).To(Equal(fakeID))
		Expect(devices[fakeName][0].driver).To(Equal(fakeDriver))
		Expect(devices[fakeName][0].pciAddress).To(Equal(fakeAddress))
		Expect(devices[fakeName][0].iommuGroup).To(Equal(fakeIommuGroup))
		Expect(devices[fakeName][0].numaNode).To(Equal(fakeNumaNode))
	})

	It("Should validate DPI devices", func() {
		iommuToPCIMap := make(map[string]string)
		supportedPCIDeviceMap := make(map[string]string)
		for _, pciDev := range fakePermittedHostDevices.PciHostDevices {
			// do not add a device plugin for this resource if it's being provided via an external device plugin
			if !pciDev.ExternalResourceProvider {
				supportedPCIDeviceMap[pciDev.PCIVendorSelector] = pciDev.ResourceName
			}
		}
		// discoverPermittedHostPCIDevices() will walk real PCI devices wherever the tests are running
		// It's assumed here that it will find a PCI device at 0000:00:00.0
		pciDevices := discoverPermittedHostPCIDevices(supportedPCIDeviceMap)
		devs := constructDPIdevices(pciDevices[fakeName], iommuToPCIMap)
		Expect(devs[0].ID).To(Equal(fakeIommuGroup))
		Expect(devs[0].Topology.Nodes[0].ID).To(Equal(int64(fakeNumaNode)))
	})
	It("Should update the device list according to the configmap", func() {
		By("creating a cluster config")
		kv := &v1.KubeVirt{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kubevirt",
				Namespace: "kubevirt",
			},
			Spec: v1.KubeVirtSpec{
				Configuration: v1.KubeVirtConfiguration{
					DeveloperConfiguration: &v1.DeveloperConfiguration{},
				},
			},
			Status: v1.KubeVirtStatus{
				Phase: v1.KubeVirtPhaseDeploying,
			},
		}
		fakeClusterConfig, _, kvStore := testutils.NewFakeClusterConfigUsingKV(kv)

		By("creating an empty device controller")
		var noDevices []Device
		deviceController := NewDeviceController("master", 100, "rw", noDevices, fakeClusterConfig, fakeNodeStore)

		By("adding a host device to the cluster config")
		kvConfig := kv.DeepCopy()
		kvConfig.Spec.Configuration.DeveloperConfiguration.FeatureGates = []string{featuregate.HostDevicesGate}
		kvConfig.Spec.Configuration.PermittedHostDevices = &v1.PermittedHostDevices{
			PciHostDevices: []v1.PciHostDevice{
				{
					PCIVendorSelector: fakeID,
					ResourceName:      fakeName,
				},
			},
		}
		testutils.UpdateFakeKubeVirtClusterConfig(kvStore, kvConfig)
		permittedDevices := fakeClusterConfig.GetPermittedHostDevices()
		Expect(permittedDevices).ToNot(BeNil(), "something went wrong while parsing the configmap(s)")
		Expect(permittedDevices.PciHostDevices).To(HaveLen(1), "the fake device was not found")

		By("ensuring a device plugin gets created for our fake device")
		enabledDevicePlugins, disabledDevicePlugins := deviceController.splitPermittedDevices(
			deviceController.updatePermittedHostDevicePlugins(),
		)
		// SEV plugin is on-by-default at Beta, so assert on our fake device, not the whole set.
		Expect(enabledDevicePlugins).To(HaveKey(fakeName), "a device plugin wasn't created for the fake device")
		Expect(disabledDevicePlugins).ToNot(HaveKey(fakeName), "the fake device plugin should not be disabled")
		// Manually adding the enabled plugin, since the device controller is not actually running
		deviceController.startedPlugins[fakeName] = controlledDevice{devicePlugin: enabledDevicePlugins[fakeName]}

		By("deletting the device from the configmap")
		kvConfig.Spec.Configuration.PermittedHostDevices = &v1.PermittedHostDevices{}
		testutils.UpdateFakeKubeVirtClusterConfig(kvStore, kvConfig)
		permittedDevices = fakeClusterConfig.GetPermittedHostDevices()
		Expect(permittedDevices).ToNot(BeNil(), "something went wrong while parsing the configmap(s)")
		Expect(permittedDevices.PciHostDevices).To(BeEmpty(), "the fake device was not deleted")

		By("ensuring the device plugin gets stopped")
		enabledDevicePlugins, disabledDevicePlugins = deviceController.splitPermittedDevices(
			deviceController.updatePermittedHostDevicePlugins(),
		)
		Expect(enabledDevicePlugins).ToNot(HaveKey(fakeName), "the fake device plugin should no longer be enabled")
		Expect(disabledDevicePlugins).To(HaveKey(fakeName), "the fake device plugin did not get disabled")
	})
})

var _ = Describe("Physical Function Detection", func() {
	var tmpSysDir string

	BeforeEach(func() {
		tmpSysDir = GinkgoT().TempDir()
	})

	Context("When checking SR-IOV Physical Functions", func() {
		It("Should identify a PF by sriov_totalvfs file", func() {
			pciAddress := "0009:01:00.0"
			pfDir := filepath.Join(tmpSysDir, pciAddress)
			err := os.Mkdir(pfDir, 0755)
			Expect(err).ToNot(HaveOccurred())

			f, err := os.Create(filepath.Join(pfDir, "sriov_totalvfs"))
			Expect(err).ToNot(HaveOccurred())
			Expect(f.Close()).ToNot(HaveOccurred())

			Expect(handler.IsPhysicalFunction(tmpSysDir, pciAddress)).To(BeTrue())
		})

		It("Should not identify a VF as a PF", func() {
			pciAddress := "0009:01:00.1"
			vfDir := filepath.Join(tmpSysDir, pciAddress)
			err := os.Mkdir(vfDir, 0755)
			Expect(err).ToNot(HaveOccurred())

			Expect(handler.IsPhysicalFunction(tmpSysDir, pciAddress)).To(BeFalse())
		})

		It("Should handle non-existent directories gracefully", func() {
			Expect(handler.IsPhysicalFunction(tmpSysDir, "0009:01:00.1")).To(BeFalse())
		})
	})
})

var _ = Describe("vGPU Profile Detection", func() {
	var tmpSysDir string

	BeforeEach(func() {
		tmpSysDir = GinkgoT().TempDir()
	})

	Context("When checking for vGPU profiles", func() {
		It("Should identify a device with vGPU profile assigned", func() {
			pciAddress := "0009:01:00.1"
			vfDir := filepath.Join(tmpSysDir, pciAddress)
			deviceDir := filepath.Join(vfDir, "nvidia")
			err := os.MkdirAll(deviceDir, 0755)
			Expect(err).ToNot(HaveOccurred())

			// Create current_vgpu_type file with non-zero value (profile assigned)
			vgpuTypeFile := filepath.Join(deviceDir, "current_vgpu_type")
			err = os.WriteFile(vgpuTypeFile, []byte("256\n"), 0644)
			Expect(err).ToNot(HaveOccurred())

			Expect(handler.HasVGPUProfile(tmpSysDir, pciAddress)).To(BeTrue())
		})

		It("Should not identify a device without vGPU profile", func() {
			pciAddress := "0009:01:00.1"
			vfDir := filepath.Join(tmpSysDir, pciAddress)
			err := os.Mkdir(vfDir, 0755)
			Expect(err).ToNot(HaveOccurred())

			Expect(handler.HasVGPUProfile(tmpSysDir, pciAddress)).To(BeFalse())
		})

		It("Should handle device with zero vGPU type (no profile assigned)", func() {
			pciAddress := "0009:01:00.1"
			vfDir := filepath.Join(tmpSysDir, pciAddress)
			deviceDir := filepath.Join(vfDir, "nvidia")
			err := os.MkdirAll(deviceDir, 0755)
			Expect(err).ToNot(HaveOccurred())

			// Create current_vgpu_type file with zero value (no profile assigned)
			vgpuTypeFile := filepath.Join(deviceDir, "current_vgpu_type")
			err = os.WriteFile(vgpuTypeFile, []byte("0\n"), 0644)
			Expect(err).ToNot(HaveOccurred())

			Expect(handler.HasVGPUProfile(tmpSysDir, pciAddress)).To(BeFalse())
		})
	})
})

func TestPCIDeviceHealthRecoversRecreatedVFIOGroup(t *testing.T) {
	const group = "17"
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	device := &PCIDevice{pciAddress: fakeAddress, pciID: fakeID, driver: fakeDriver, iommuGroup: group}
	plugin := NewPCIDevicePlugin([]*PCIDevice{device}, fakeName)
	plugin.deviceRoot = root
	plugin.socketPath = filepath.Join(root, "plugin.sock")
	sysfs := filepath.Join(root, pciBasePath, device.pciAddress)
	vfio := filepath.Join(root, vfioDevicePath)
	node := filepath.Join(vfio, group)
	groupLink := filepath.Join(sysfs, "iommu_group")
	driverLink := filepath.Join(sysfs, "driver")

	check(os.MkdirAll(sysfs, 0755))
	check(os.MkdirAll(vfio, 0755))
	check(os.WriteFile(plugin.socketPath, nil, 0600))
	check(os.WriteFile(filepath.Join(sysfs, "uevent"), []byte("PCI_ID=DEAD:BEEF\n"), 0600))
	check(os.Symlink(group, groupLink))
	check(os.Symlink(fakeDriver, driverLink))
	exposeGroup := func() {
		t.Helper()
		check(os.Symlink("/dev/null", node))
	}
	stream := &pciHealthStream{updates: make(chan deviceHealth, 8)}
	stop := make(chan struct{})
	plugin.stop = stop
	results := make(chan error, 2)
	rescan := make(chan time.Time, 1)
	go func() { results <- plugin.ListAndWatch(&pluginapi.Empty{}, stream) }()
	go func() { results <- plugin.healthCheck(rescan) }()
	t.Cleanup(func() {
		close(stop)
		for range 2 {
			select {
			case err := <-results:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(3 * time.Second):
				t.Error("PCI health watcher or ListAndWatch did not stop")
			}
		}
	})
	expectHealth := func(health string) {
		t.Helper()
		select {
		case update := <-stream.updates:
			if update.DevId != group || update.Health != health {
				t.Fatalf("expected VFIO group %s to be %s, got %+v", group, health, update)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("did not report VFIO group %s as %s", group, health)
		}
	}

	expectUnavailable := func() {
		t.Helper()
		if health := plugin.pciDeviceHealth(device); health != pluginapi.Unhealthy {
			t.Fatalf("expected VFIO group %s to be unavailable, got %s", group, health)
		}
	}

	expectHealth(pluginapi.Unhealthy)
	exposeGroup()
	expectHealth(pluginapi.Healthy)
	check(os.Remove(node))
	expectHealth(pluginapi.Unhealthy)
	exposeGroup()
	expectHealth(pluginapi.Healthy)

	// Another VFIO function can recreate the group before the original driver binds.
	check(os.Remove(node))
	expectHealth(pluginapi.Unhealthy)
	check(os.Remove(driverLink))
	exposeGroup()
	expectUnavailable()
	check(os.Symlink(fakeDriver, driverLink))
	rescan <- time.Now()
	expectHealth(pluginapi.Healthy)

	// Detect an unbind even when another function keeps the VFIO file present.
	check(os.Remove(driverLink))
	rescan <- time.Now()
	expectHealth(pluginapi.Unhealthy)
	check(os.Symlink(fakeDriver, driverLink))
	rescan <- time.Now()
	expectHealth(pluginapi.Healthy)

	// Reusing the old group number must not make the original device healthy.
	check(os.Remove(node))
	expectHealth(pluginapi.Unhealthy)
	check(os.Remove(groupLink))
	check(os.Symlink("105", groupLink))
	exposeGroup()
	expectUnavailable()
}

type pciHealthStream struct {
	pluginapi.DevicePlugin_ListAndWatchServer
	updates chan deviceHealth
}

func (stream *pciHealthStream) Send(response *pluginapi.ListAndWatchResponse) error {
	for _, device := range response.Devices {
		stream.updates <- deviceHealth{DevId: device.ID, Health: device.Health}
	}
	return nil
}
