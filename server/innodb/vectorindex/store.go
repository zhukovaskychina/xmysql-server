package vectorindex

// Store persists fixed-size vector index pages.
type Store interface {
	ReadPage(pageNo uint32) ([]byte, error)
	WritePage(pageNo uint32, data []byte) error
	AllocatePage() (uint32, error)
	Sync() error
	Close() error
}
