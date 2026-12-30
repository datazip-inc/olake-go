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
	sysVendorPath   = "/sys/class/dmi/id/sys_vendor"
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

// placeholderUUIDs are SMBIOS UUIDs that firmware gives many machines alike, as Linux shows them;
// productUUID also matches each in the other byte order (see swapUUIDFields). Each one is in the
// deny-list of a project that reads the same value to tell machines apart, or was reported on
// several machines. A wrong entry only costs that one machine its stable ID, never merges users.
var placeholderUUIDs = []string{
	// AMI Aptio BIOS default, the most common one: ASRock, ZOTAC, ASUS and NEC boards, mini PCs
	// (Protectli, GPD), NAS (TerraMaster). In osquery (core/system.cpp kPlaceholderHardwareUUIDList),
	// FreeBSD (libexec/rc/rc.d/hostid), FOG, GLPI, Rockstor and Red Hat bug 1842829.
	"03000200-0400-0500-0006-000700080009",
	// InsydeH2O UEFI default: Asustor and Synology NAS. FreeBSD commit bf847ea ("caused MAC
	// addresses to clash"), FOG, Comfy Desktop.
	"12345678-1234-5678-90ab-cddeefaabbcc",
	// Found by osquery on real machines (PR osquery/osquery#4374), copied by Vanta and GitGuardian.
	"03020100-0504-0706-0809-0a0b0c0d0e0f",
	"10000000-0000-8000-0040-000000000000",
	// HPE ProLiant ML110 G6: one admin found it on ~800 servers, another on ~1,500 (HPE community,
	// "Same UUID on many HP Proliant Server").
	"33221100-5544-7766-8899-aabbccddeeff",
	// Dell builds its UUID from "DELL" and the service tag, so a board with no tag gets one shared
	// value: tag of zero bytes (FreeBSD, mltk), tag of spaces (mltk, a Dell Vostro 330 in GLPI).
	"4c4c4544-0000-2010-8020-80c04f202020",
	"4c4c4544-0020-2010-8020-a0c04f202020",
	// Fill patterns from FreeBSD's and mltk's (bwLehrpool netboot) lists; the second also in Rockstor.
	"11111111-2222-3333-4444-555555555555",
	"00000000-0000-0000-0807-060504030201",
	// Jetway NF541 boards: FreeBSD commit dca2ad4 ("All Jetway NF541 seem to have the same UUID").
	"3b903780-4f79-1018-816e-aeb2724778a7",
	// From FreeNAS machines, in FreeBSD's list since 2015 (commit 3f6cf39); vendor not named.
	"07090201-0103-0301-0807-060504030201",
	"890e2d14-cacd-45d1-ae66-bc80e8bfeb0f",
	"8e275844-178f-44a8-aceb-a7d7e5178c63",
	"dc698397-fa54-4cf2-82c8-b1b5307a6a7f",
	// The rest have one source each.
	// ByteDance Elkeid agent (agent/id.go), next to the AMI value.
	"02000100-0300-0400-0005-000600070008",
	// Two HP computers (FusionInventory issue #689), in GLPI's default list.
	"6ab5b300-538d-1014-9fb5-b0684d007b53",
	// GIADA N70E-DR boards (Rockstor).
	"5c4606fa-192f-453a-b299-7b088c63bb9b",
	// mltk's list: a fill pattern, a cloned Dell board, and one unnamed.
	"00000000-0000-0000-0102-030405060708",
	"4c4c4544-0046-3310-805a-b6c04f4b4d31",
	"a023157c-f692-11de-977c-7f0f26276f33",
	// White-box fill patterns: Vanta agent installer, Breeze RMM, Comfy Desktop, a FOG issue (#198).
	"01234567-8910-1112-1314-151617181920",
	"01234567-8901-2345-6789-012345678901",
	"01234567-89ab-cdef-0123-456789abcdef",
	"12345678-9012-3456-7890-abcdefabcdef",
}

// productUUID returns the machine's SMBIOS UUID in lower case, or "" when it cannot be read (not
// root, no DMI as on Docker Desktop for Mac) or is a value that many machines share.
func productUUID() string {
	raw, err := os.ReadFile(productUUIDPath)
	if err != nil {
		return ""
	}
	uuid := strings.ToLower(strings.TrimSpace(string(raw)))
	// A UUID is 32 hex digits once its dashes go. Text such as "Not Settable" is not one.
	digits := strings.ReplaceAll(uuid, "-", "")
	if len(digits) != 32 || isSharedUUID(digits) {
		return ""
	}
	return uuid
}

// isSharedUUID reports whether digits, a UUID without dashes, is one that different machines share:
// a firmware placeholder, or a UUID a VM tool derives from the VM's name.
func isSharedUUID(digits string) bool {
	// Placeholders of one or two digits (all 0s, all Fs, 5858..., fefe..., ffffffff-ffff-0000...);
	// a random UUID has three or more.
	distinct := map[rune]bool{}
	for _, d := range digits {
		distinct[d] = true
	}
	// FreeBSD also rejects any UUID that ends in 24 Fs.
	if len(distinct) <= 2 || strings.Trim(digits[8:], "f") == "" {
		return true
	}
	swapped := swapUUIDFields(digits)
	for _, placeholder := range placeholderUUIDs {
		placeholder = strings.ReplaceAll(placeholder, "-", "")
		if digits == placeholder || swapped == placeholder {
			return true
		}
	}
	// Some VM tools derive the UUID from the VM's name (version 3 or 5), so every user's VM with the
	// same name has the same one: Multipass 1.16.2+ on QEMU ("primary", "docker") and KubeVirt before
	// 1.6, which OpenShift Virtualization shows as "Red Hat". Real machines can look version 3 or 5 too
	// (Dell puts service tag characters there, GCP uses version 5), so only these vendors' are dropped.
	if (digits[12] == '3' || digits[12] == '5') && strings.ContainsRune("89ab", rune(digits[16])) {
		vendor, _ := os.ReadFile(sysVendorPath)
		switch strings.TrimSpace(string(vendor)) {
		case "QEMU", "KubeVirt", "Red Hat":
			return true
		}
	}
	return false
}

// swapUUIDFields returns digits with its first three fields byte-reversed. Firmware stores those
// fields little-endian from SMBIOS 2.6 on, and Linux turns them back only for firmware that says
// it is 2.6 or later; older firmware shows them as stored. So one placeholder can read either way
// (AMI's 03000200-0400-0500-... shows as 00020003-0004-0005-... on old boards), and the swapped form
// is checked too.
func swapUUIDFields(d string) string {
	return d[6:8] + d[4:6] + d[2:4] + d[:2] + d[10:12] + d[8:10] + d[14:16] + d[12:14] + d[16:]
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
