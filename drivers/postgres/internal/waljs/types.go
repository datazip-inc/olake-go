package waljs

import (
	"crypto/tls"
	"net/url"
	"time"

	"github.com/datazip-inc/olake/types"
	"github.com/jackc/pglogrepl"
	"golang.org/x/crypto/ssh"
)

type Config struct {
	Tables              *types.Set[types.StreamInterface]
	Connection          url.URL
	SSHClient           *ssh.Client
	ReplicationSlotName string
	InitialWaitTime     time.Duration
	TLSConfig           *tls.Config
	BatchSize           int
	// Publications is used with pgoutput
	Publication string
	// PreserveToastValues marks columns Postgres could not send (unchanged TOAST) so the destination can recover them.
	PreserveToastValues bool
}

type WALState struct {
	LSN string `json:"lsn"`
}

func (s *WALState) IsEmpty() bool {
	return s == nil || s.LSN == ""
}

type ReplicationSlot struct {
	SlotType   string        `db:"slot_type"`
	Plugin     string        `db:"plugin"`
	LSN        pglogrepl.LSN `db:"confirmed_flush_lsn"`
	CurrentLSN pglogrepl.LSN `db:"current_lsn"`
}
