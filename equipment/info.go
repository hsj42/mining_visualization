package equipment

import (
	"modul/company"
	"sync"
	"sync/atomic"
	"time"
)

type ItemType string

const (
	NFT1 ItemType = "nft1"
	NFT2 ItemType = "nft2"
	NFT3 ItemType = "nft3"
)

type Item struct {
	Title  string    `json:"title"`
	Price  int64     `json:"price"`
	Status bool      `json:"purchased"`
	TIme   time.Time `json:"purchased time"`
}

type Store struct {
	Items        map[ItemType]*Item
	StoreBalance atomic.Int64
	Company      *company.CompanyInfo
	History      map[ItemType]Item
	mtx          sync.Mutex
	mtxR         sync.RWMutex
}

func NewStore(company *company.CompanyInfo) *Store {
	items := make(map[ItemType]*Item)
	items[NFT1] = &Item{
		Title:  "Purple NFT",
		Price:  5000,
		Status: false,
	}
	items[NFT2] = &Item{
		Title:  "Silver NFT",
		Price:  10000,
		Status: false,
	}
	items[NFT3] = &Item{
		Title:  "Diamond NFT",
		Price:  15000,
		Status: false,
	}

	return &Store{
		Items:        items,
		StoreBalance: atomic.Int64{},
		Company:      company,
		History:      make(map[ItemType]Item),
	}
}
