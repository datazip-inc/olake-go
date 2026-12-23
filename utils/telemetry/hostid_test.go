package telemetry

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSAUID is a made-up ServiceAccount UID.
const testSAUID = "9f1c2d3e-4b5a-6978-8a9b-0c1d2e3f4a5b"

// fakeJWT builds a token with the given claims; Kubernetes signs it, but only the payload is read.
func fakeJWT(claims string) string {
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"RS256"}`)) + "." + enc([]byte(claims)) + "." + enc([]byte("signature"))
}

// boundToken is a ServiceAccount token as Kubernetes 1.21+ mounts it.
func boundToken(uid string) string {
	return fakeJWT(`{"kubernetes.io":{"namespace":"olake","serviceaccount":{"name":"default","uid":"` + uid + `"}}}`)
}

// TestGetHostID covers which machine value the user ID is built from. A wrong pick either splits
// one machine into many users or, worse, merges different machines into one.
func TestGetHostID(t *testing.T) {
	const (
		fsid        = uint64(0x1122334455667788) // made up
		fsidHex     = "1122334455667788"
		xfsMagic    = uint32(0x58465342)
		dockerOS    = "6.12.76-linuxkit\n"
		wslOS       = "5.15.167.4-microsoft-standard-WSL2\n"
		serverOS    = "6.8.0-1021-aws\n"
		podHosts    = "# Kubernetes-managed hosts file.\n127.0.0.1\tlocalhost\n"
		dockerHosts = "127.0.0.1\tlocalhost\n"
		vmUUID      = "EC2A1B2C-3D4E-5F60-7182-93A4B5C6D7E8\n" // made up, upper case as some firmware writes it
		vmUUIDSeed  = "product-uuid\x00ec2a1b2c-3d4e-5f60-7182-93a4b5c6d7e8"
	)
	testCases := []struct {
		name       string
		token      string // written to the ServiceAccount token path; empty means no token
		k8sEnv     string // KUBERNETES_SERVICE_HOST
		hosts      string // /etc/hosts
		fsType     uint32
		fsid       uint64
		statFails  bool
		osRelease  string
		uuid       string // SMBIOS product_uuid; empty means it cannot be read
		wantSource string // empty means no host ID
		wantSeed   string // the value hashed
	}{
		{name: "kubernetes bound token", token: boundToken(testSAUID), k8sEnv: "10.96.0.1", hosts: podHosts, fsType: ext4Magic, fsid: fsid, osRelease: serverOS, uuid: vmUUID, wantSource: idSourceK8s, wantSeed: "k8s\x00" + testSAUID},
		{name: "kubernetes legacy token", token: fakeJWT(`{"kubernetes.io/serviceaccount/service-account.uid":"` + testSAUID + `"}`), k8sEnv: "10.96.0.1", hosts: podHosts, wantSource: idSourceK8s, wantSeed: "k8s\x00" + testSAUID},
		// automountServiceAccountToken: false, as OLake's Helm job pods set: the node's values must not be used
		{name: "kubernetes without token", k8sEnv: "10.96.0.1", hosts: podHosts, fsType: ext4Magic, fsid: fsid, osRelease: serverOS, uuid: vmUUID},
		{name: "kubernetes found by env alone", k8sEnv: "10.96.0.1", hosts: dockerHosts, osRelease: serverOS, uuid: vmUUID},
		{name: "kubernetes found by hosts file alone", hosts: podHosts, osRelease: serverOS, uuid: vmUUID},
		{name: "kubernetes token without uid", token: fakeJWT(`{"sub":"system:serviceaccount:olake:default"}`), k8sEnv: "10.96.0.1", hosts: podHosts, uuid: vmUUID},
		// a token mounted by hand outside Kubernetes is not read
		{name: "token outside kubernetes", token: boundToken(testSAUID), hosts: dockerHosts, osRelease: serverOS, uuid: vmUUID, wantSource: idSourceProductUUID, wantSeed: vmUUIDSeed},
		{name: "token that is not a JWT", token: "not-a-token", k8sEnv: "10.96.0.1", hosts: podHosts},
		{name: "token with a payload that is not JSON", token: "a." + base64.RawURLEncoding.EncodeToString([]byte("text")) + ".c", k8sEnv: "10.96.0.1", hosts: podHosts},
		{name: "docker desktop", hosts: dockerHosts, fsType: ext4Magic, fsid: fsid, osRelease: dockerOS, wantSource: idSourceDockerDesktop, wantSeed: "docker-desktop\x00" + fsidHex},
		{name: "docker desktop on windows", hosts: dockerHosts, fsType: ext4Magic, fsid: fsid, osRelease: wslOS, wantSource: idSourceDockerDesktop, wantSeed: "docker-desktop\x00" + fsidHex},
		{name: "docker desktop with an smbios uuid", hosts: dockerHosts, fsType: ext4Magic, fsid: fsid, osRelease: wslOS, uuid: vmUUID, wantSource: idSourceDockerDesktop, wantSeed: "docker-desktop\x00" + fsidHex},
		// XFS reports a device number and tmpfs a new ID per mount: neither identifies a machine
		{name: "docker desktop on xfs", hosts: dockerHosts, fsType: xfsMagic, fsid: fsid, osRelease: dockerOS},
		{name: "docker desktop with a zero filesystem id", hosts: dockerHosts, fsType: ext4Magic, fsid: 0, osRelease: dockerOS},
		{name: "docker desktop without a filesystem id", statFails: true, osRelease: dockerOS},
		// clouds give each VM its own UUID, also VMs from one image, which share their disk ID
		{name: "linux vm", hosts: dockerHosts, fsType: ext4Magic, fsid: fsid, osRelease: serverOS, uuid: vmUUID, wantSource: idSourceProductUUID, wantSeed: vmUUIDSeed},
		// cloud kernels never carry Docker Desktop's names, so a VM's shared disk ID is never used
		{name: "azure vm", hosts: dockerHosts, fsType: ext4Magic, fsid: fsid, osRelease: "6.8.0-1051-azure\n", uuid: vmUUID, wantSource: idSourceProductUUID, wantSeed: vmUUIDSeed},
		// not root, no DMI, or the binary run directly on macOS or Windows: the disk ID is never used
		{name: "linux without an smbios uuid", hosts: dockerHosts, fsType: ext4Magic, fsid: fsid, osRelease: serverOS},
		// firmware placeholders are the same on many boards
		{name: "smbios uuid of zeros", hosts: dockerHosts, osRelease: serverOS, uuid: "00000000-0000-0000-0000-000000000000\n"},
		{name: "smbios uuid that is not a uuid", hosts: dockerHosts, osRelease: serverOS, uuid: "Not Settable\n"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pointAt(t, &saTokenPath, filepath.Join(dir, "token"), tc.token)
			pointAt(t, &etcHostsPath, filepath.Join(dir, "hosts"), tc.hosts)
			pointAt(t, &osReleasePath, filepath.Join(dir, "osrelease"), tc.osRelease)
			pointAt(t, &productUUIDPath, filepath.Join(dir, "product_uuid"), tc.uuid)
			t.Setenv("KUBERNETES_SERVICE_HOST", tc.k8sEnv)
			stubStatFS(t, tc.fsType, tc.fsid, !tc.statFails)

			id, source := getHostID()

			assert.Equal(t, tc.wantSource, source)
			if tc.wantSource == "" {
				assert.Empty(t, id)
				return
			}
			assert.Equal(t, hashID(tc.wantSeed), id)
			assert.Regexp(t, "^[0-9a-f]{32}$", id)
		})
	}
}

// TestHashIDIsStable pins the hash itself. Runs without user_id.txt (--no-save, new job folders)
// recompute the ID, so a changed salt or seed format would make every such machine a new user.
func TestHashIDIsStable(t *testing.T) {
	assert.Equal(t, "50ba1c2cebdd951cbc66ce5724c2ad54", hashID("k8s\x00"+testSAUID))
}

// pointAt makes *path a file with content, or a path that does not exist when content is empty.
func pointAt(t *testing.T, path *string, file, content string) {
	t.Helper()
	if content != "" {
		require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
	}
	previous := *path
	*path = file
	t.Cleanup(func() { *path = previous })
}

func stubStatFS(t *testing.T, fsType uint32, fsid uint64, ok bool) {
	t.Helper()
	previous := statFS
	statFS = func(string) (uint32, uint64, bool) { return fsType, fsid, ok }
	t.Cleanup(func() { statFS = previous })
}

// stubHost makes getHostID see a pod whose ServiceAccount has uid, or, with uid "", a machine
// with no trusted value, so tests do not depend on the machine they run on.
func stubHost(t *testing.T, uid string) {
	t.Helper()
	dir := t.TempDir()
	token, k8sEnv := "", ""
	if uid != "" {
		token, k8sEnv = boundToken(uid), "10.96.0.1"
	}
	pointAt(t, &saTokenPath, filepath.Join(dir, "token"), token)
	pointAt(t, &etcHostsPath, filepath.Join(dir, "hosts"), "")
	pointAt(t, &productUUIDPath, filepath.Join(dir, "product_uuid"), "")
	t.Setenv("KUBERNETES_SERVICE_HOST", k8sEnv)
	stubStatFS(t, 0, 0, false)
}
