package pipeline

import "sync/atomic"

// Stats counts a sync's rows and bytes. Threads add to it live and roll their part back when a
// unit fails; protocol reads it for the sync's progress and final counts.
type Stats struct {
	TotalRecordsToSync atomic.Int64 // total records that are required to sync
	ReadCount          atomic.Int64 // records that got read
	RecordsFiltered    atomic.Int64 // records that got filtered
	ThreadCount        atomic.Int64 // total number of writer threads
	BytesRead          atomic.Int64 // source bytes read (added live per record via Push, rolled back on chunk/run failure)
}
