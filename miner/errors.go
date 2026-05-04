package miner

import "errors"

var (
	ErrNotEnoughMiners = errors.New("error, not enough miners")
	ErrNeedEnergy      = errors.New("error, need energy timeout")
)
