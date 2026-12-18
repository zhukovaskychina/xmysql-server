package basic

// BlobReclaim is a self-contained retirement plan. Each page can be
// checked separately even after the chain head has been freed or reused.
type BlobReclaim struct {
	SpaceID uint32
	Pages   []RetiredPage
}

type RetiredPage struct {
	No   uint32
	Hash [32]byte
}
