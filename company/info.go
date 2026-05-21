package company

import (
	"errors"
	"modul/miner"
	"modul/types"
	"sync"
	"sync/atomic"
)

type StoreOperator interface {
	AddCoins(coin types.Coin)
	GetStatuses() bool
}

var (
	ErrDontHaveMinerByType = errors.New("dont have miners for this type")
	ErrZeroRemoveValue     = errors.New("you cant remove zero miners")
)

type CompanyInfo struct {
	AllMiners   map[int64]*miner.MinerInfo
	TotalCoin   atomic.Int64
	TotalEnergy atomic.Int64
	store       StoreOperator
	mtx         sync.Mutex
}

func NewCompanyInfo() *CompanyInfo {
	return &CompanyInfo{
		AllMiners:   make(map[int64]*miner.MinerInfo),
		TotalCoin:   atomic.Int64{},
		TotalEnergy: atomic.Int64{},
		mtx:         sync.Mutex{},
		store:       nil,
	}
}

func (c *CompanyInfo) SetStore(store StoreOperator) {
	c.store = store
}
