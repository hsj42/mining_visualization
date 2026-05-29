package miner

import "errors"

var (
	ErrNotEnoughMiners = errors.New("error, not enough miners")
	ErrEnergyTimeout   = errors.New("error, wait energy timeout")
	ErrNeedEnergy      = errors.New("error, need energy")
	ErrMiningStopped   = errors.New("mining stopped")
)
