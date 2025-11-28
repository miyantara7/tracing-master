package lib

import (
	"sync"
)

type Storages struct {
	items map[string]interface{}
	sync.RWMutex
}

func NewStorages() *Storages {
	return &Storages{
		items: map[string]interface{}{},
	}
}

func (c *Storages) Store(id string, it interface{}) {
	c.Lock()
	c.items[id] = it
	c.Unlock()
}

func (c *Storages) Load(id string) (it interface{}, ok bool) {
	c.RLock()
	it, ok = c.items[id]
	c.RUnlock()
	return it, ok
}

func (c *Storages) Delete(id string) {
	c.Lock()
	delete(c.items, id)
	c.Unlock()
}

func (c *Storages) LoadAll() (res []interface{}) {
	c.RLock()
	it := c.items
	c.RUnlock()
	for _, s := range it {
		res = append(res, s)
	}
	return res

}

func (c *Storages) Count() int {
	c.RLock()
	it := c.items
	c.RUnlock()
	return len(it)
}
