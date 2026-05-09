package equipment

import (
	"errors"
	"fmt"
)

var (
	ErrUndefinedItem      = errors.New("undefined item failed request")
	ErrNeedMoney          = errors.New("failed to buy item, need money")
	ErrItemDone           = errors.New("failed by this item already purchased")
	ErrItemHistoryCreated = errors.New("failed by this item already added to base")
)

func PrintErrUndefinedItem(item ItemType) {
	fmt.Printf("undefined item: %v", item)
}

func PrintErrNeedMoney(item ItemType) {
	fmt.Printf("you need money for buy: %v", item)
}

func PrintItemDone(item ItemType) {
	fmt.Printf("this item is already purchased: %v", item)
}

func PrintErrItemHistory(item ItemType) {
	fmt.Printf("this item is already added to history")
}

