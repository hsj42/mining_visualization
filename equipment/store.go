package equipment

import (
	"modul/types"
	"time"
)

func (s *Store) Buyitem(title ItemType) error {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	itemOne, ok := s.Items[title]
	if !ok {
		PrintErrUndefinedItem(title)
		return ErrUndefinedItem
	}

	if itemOne.Status {
		PrintItemDone(title)
		return ErrItemDone
	}

	if int64(s.Company.GetTotalCoin()) < itemOne.Price {
		PrintErrNeedMoney(title)
		return ErrNeedMoney
	}

	s.Company.SpendCoin(types.Coin(itemOne.Price))
	s.StoreBalance.Add(itemOne.Price)
	now := time.Now()
	itemOne.Status = true
	itemOne.TIme = now
	s.Items[title] = itemOne

	if _, exists := s.History[title]; exists {
		PrintErrItemHistory(title)
		return ErrItemHistoryCreated
	}

	s.History[title] = Item{
		Title:  itemOne.Title,
		Price:  itemOne.Price,
		Status: itemOne.Status,
		TIme:   now,
	}
	return nil
}

func (s *Store) GetStatuses() bool {
	s.mtxR.RLock()
	defer s.mtxR.RUnlock()

	for _, v := range s.Items {
		if !v.Status {
			return true
		}
	}
	return false
}

func (s *Store) GetPrice(title ItemType) (int64, error) {
	s.mtxR.RLock()
	defer s.mtxR.RUnlock()

	item, ok := s.Items[title]
	if !ok {
		PrintErrUndefinedItem(title)
		return 0, ErrUndefinedItem
	}

	return item.Price, nil
}

func (s *Store) GetStatus(title ItemType) (bool, error) {
	s.mtxR.RLock()
	defer s.mtxR.RUnlock()

	item, ok := s.Items[title]
	if !ok {
		PrintErrUndefinedItem(title)
		return false, ErrUndefinedItem
	}

	return item.Status, nil
}

func (s *Store) GetStoreBank() int64 {
	return s.StoreBalance.Load()
}

func (s *Store) AddCoins(coin types.Coin) {
	s.StoreBalance.Add(int64(coin))
}

func (s *Store) ItemIsTrue(title ItemType) bool {
	s.mtxR.RLock()
	defer s.mtxR.RUnlock()

	if _, ok := s.Items[title]; !ok {
		return false
	}

	return true
}

func (s *Store) GetItemInHistory(title ItemType) bool {
	s.mtxR.RLock()
	defer s.mtxR.RUnlock()

	if _, ok := s.History[title]; !ok {
		return false
	}

	return true
}
