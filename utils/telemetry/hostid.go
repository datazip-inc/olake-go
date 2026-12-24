package telemetry

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const (
	// hostIDSalt keeps the machine values out of reach of a plain sha256 lookup.
	hostIDSalt = "olake-telemetry-uid-v1\x00"
	// ext4Magic is the type of Docker Desktop's disk, which gets a random UUID when formatted.
	ext4Magic uint32 = 0xEF53
	// k8sHostsHeader starts the /etc/hosts kubelet writes into every pod.
	k8sHostsHeader = "# Kubernetes-managed hosts file"
)

// Variables so tests can point them at temporary files.
var (
	saTokenPath   = "/var/run/secrets/kubernetes.io/serviceaccount/token" //nolint:gosec // a file path, not a credential
	etcHostsPath  = "/etc/hosts"
	osReleasePath = "/proc/sys/kernel/osrelease"
	// productUUIDPath is the SMBIOS UUID; the kernel lets only root read it.
	productUUIDPath = "/sys/class/dmi/id/product_uuid"
	// statFS returns the type and ID of the filesystem holding path; ok is false where it cannot be read.
	statFS = filesystemID
)

// hashID salts and hashes seed into 32 hex characters, the shape of the user IDs OLake generates.
func hashID(seed string) string {
	sum := sha256.Sum256([]byte(hostIDSalt + seed))
	return hex.EncodeToString(sum[:])[:32]
}

// getHostID returns an ID that is the same for every OLake run on this machine or Kubernetes
// ServiceAccount, whatever folder the job uses, and where it came from. The ID is "" when no
// value is trusted to tell machines apart. Only hashes leave the process.
func getHostID() (id, source string) {
	if inKubernetes() {
		if uid := serviceAccountUID(); uid != "" {
			return hashID("k8s\x00" + uid), idSourceK8s
		}
		// Without a token, the machine values are the node's: they would change with the node.
		return "", ""
	}
	release, _ := os.ReadFile(osReleasePath)
	if bytes.Contains(release, []byte("linuxkit")) || bytes.Contains(release, []byte("microsoft")) {
		// The kernel is the one containers run on, not the host OS's, so this finds Docker Desktop
		// on Mac, Windows and Linux alike (and Docker Engine inside WSL2). Desktop formats its disk
		// on install and mounts /etc/hosts from it, so every container on the machine sees the same
		// ID, and every install a new one.
		fsType, fsid, ok := statFS(etcHostsPath)
		if !ok || fsid == 0 || fsType != ext4Magic {
			return "", ""
		}
		return hashID(fmt.Sprintf("docker-desktop\x00%x", fsid)), idSourceDockerDesktop
	}
	// Clouds give every VM its own SMBIOS UUID, also VMs started from one image, which share
	// their disk ID.
	if uuid := productUUID(); uuid != "" {
		return hashID("product-uuid\x00" + uuid), idSourceProductUUID
	}
	return "", ""
}

// productUUID returns the machine's SMBIOS UUID in lower case, or "" when it cannot be read (not
// root, no DMI as on Docker Desktop for Mac) or is a firmware placeholder of one repeated digit.
func productUUID() string {
	raw, err := os.ReadFile(productUUIDPath)
	if err != nil {
		return ""
	}
	uuid := strings.ToLower(strings.TrimSpace(string(raw)))
	// A UUID is 32 hex digits once its dashes go. Text such as "Not Settable" is not one, and
	// cheap boards fill the field with one digit (all 0s or all Fs), the same on every machine.
	digits := strings.ReplaceAll(uuid, "-", "")
	if len(digits) != 32 || strings.Trim(digits, digits[:1]) == "" {
		return ""
	}
	return uuid
}

// serviceAccountUID returns the UID of the pod's Kubernetes ServiceAccount from its mounted token,
// or "" outside Kubernetes or when the token is not mounted. Only the UID claim is read; the
// token itself is never kept, logged or sent.
func serviceAccountUID() string {
	token, err := os.ReadFile(saTokenPath)
	if err != nil {
		return ""
	}
	parts := strings.Split(strings.TrimSpace(string(token)), ".")
	if len(parts) != 3 {
		return ""
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return ""
	}
	var claims struct {
		// bound tokens (Kubernetes 1.21+)
		Kubernetes struct {
			ServiceAccount struct {
				UID string `json:"uid"`
			} `json:"serviceaccount"`
		} `json:"kubernetes.io"`
		// legacy Secret-based tokens
		LegacyUID string `json:"kubernetes.io/serviceaccount/service-account.uid"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return ""
	}
	if claims.Kubernetes.ServiceAccount.UID != "" {
		return claims.Kubernetes.ServiceAccount.UID
	}
	return claims.LegacyUID
}

// inKubernetes reports whether this process runs in a Kubernetes pod. Kubernetes sets
// KUBERNETES_SERVICE_HOST in every pod, and kubelet writes the pod's /etc/hosts.
func inKubernetes() bool {
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return true
	}
	hosts, _ := os.ReadFile(etcHostsPath)
	return bytes.HasPrefix(hosts, []byte(k8sHostsHeader))
}
