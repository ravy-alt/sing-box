package cachefile

import (
	"encoding/binary"
	"time"

	"github.com/sagernet/bbolt"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
)

var bucketDNSCache = []byte("dns_cache")
var bucketDNSCacheInfo = []byte("dns_cache_info")

func (c *CacheFile) StoreDNS() bool {
	return c.storeDNS
}

func (c *CacheFile) LoadDNSCache(transportName string, qName string, qType uint16) (rawMessage []byte, expireAt time.Time, loaded bool) {
	c.saveDNSCacheAccess.RLock()
	entry, cached := c.saveDNSCache[saveCacheKey{transportName, qName, qType}]
	c.saveDNSCacheAccess.RUnlock()
	if cached {
		return entry.rawMessage, entry.expireAt, true
	}
	key := buf.Get(2 + len(qName))
	binary.BigEndian.PutUint16(key, qType)
	copy(key[2:], qName)
	defer buf.Put(key)
	err := c.view(func(tx *bbolt.Tx) error {
		bucket := c.bucket(tx, bucketDNSCache)
		if bucket == nil {
			return nil
		}
		bucket = bucket.Bucket([]byte(transportName))
		if bucket == nil {
			return nil
		}
		content := bucket.Get(key)
		if len(content) < 8 {
			return nil
		}
		expireAt = time.Unix(int64(binary.BigEndian.Uint64(content[:8])), 0)
		rawMessage = make([]byte, len(content)-8)
		copy(rawMessage, content[8:])
		loaded = true
		return nil
	})
	if err != nil {
		return nil, time.Time{}, false
	}
	return
}

func (c *CacheFile) SaveDNSCache(transportName string, qName string, qType uint16, rawMessage []byte, expireAt time.Time) error {
	c.dnsCacheWriteAccess.Lock()
	defer c.dnsCacheWriteAccess.Unlock()
	value := buf.Get(8 + len(rawMessage))
	defer buf.Put(value)
	binary.BigEndian.PutUint64(value[:8], uint64(expireAt.Unix()))
	copy(value[8:], rawMessage)
	return c.batch(func(tx *bbolt.Tx) error {
		bucket, err := c.createBucket(tx, bucketDNSCache)
		if err != nil {
			return err
		}
		bucket, err = bucket.CreateBucketIfNotExists([]byte(transportName))
		if err != nil {
			return err
		}
		key := buf.Get(2 + len(qName))
		binary.BigEndian.PutUint16(key, qType)
		copy(key[2:], qName)
		defer buf.Put(key)
		return bucket.Put(key, value)
	})
}

func (c *CacheFile) SaveDNSCacheAsync(transportName string, qName string, qType uint16, rawMessage []byte, expireAt time.Time, logger logger.Logger) {
	saveKey := saveCacheKey{transportName, qName, qType}
	if !c.queueDNSCacheSave(saveKey, rawMessage, expireAt) {
		return
	}
	go c.flushPendingDNSCache(saveKey, logger)
}

func (c *CacheFile) queueDNSCacheSave(saveKey saveCacheKey, rawMessage []byte, expireAt time.Time) bool {
	c.dnsCacheWriteAccess.Lock()
	defer c.dnsCacheWriteAccess.Unlock()
	c.saveDNSCacheAccess.Lock()
	defer c.saveDNSCacheAccess.Unlock()
	if c.dnsCacheClosing {
		return false
	}
	entry := c.saveDNSCache[saveKey]
	entry.rawMessage = append([]byte(nil), rawMessage...)
	entry.expireAt = expireAt
	c.dnsCacheSequence++
	entry.sequence = c.dnsCacheSequence
	startFlush := !entry.saving
	if startFlush {
		c.dnsCacheWorkers.Add(1)
	}
	entry.saving = true
	c.saveDNSCache[saveKey] = entry
	return startFlush
}

func (c *CacheFile) flushPendingDNSCache(saveKey saveCacheKey, logger logger.Logger) {
	defer c.dnsCacheWorkers.Done()
	c.flushPendingDNSCacheWith(saveKey, logger, func(entry saveDNSCacheEntry) error {
		return c.saveDNSCacheRecord(saveKey, entry)
	})
}

func (c *CacheFile) flushPendingDNSCacheWith(saveKey saveCacheKey, logger logger.Logger, save func(saveDNSCacheEntry) error) {
	for {
		c.saveDNSCacheAccess.RLock()
		entry, loaded := c.saveDNSCache[saveKey]
		c.saveDNSCacheAccess.RUnlock()
		if !loaded {
			return
		}
		err := save(entry)
		if err != nil && logger != nil {
			logger.Warn("save DNS cache: ", err)
		}
		c.saveDNSCacheAccess.Lock()
		currentEntry, loaded := c.saveDNSCache[saveKey]
		if !loaded {
			c.saveDNSCacheAccess.Unlock()
			return
		}
		if currentEntry.sequence != entry.sequence {
			c.saveDNSCacheAccess.Unlock()
			continue
		}
		delete(c.saveDNSCache, saveKey)
		c.saveDNSCacheAccess.Unlock()
		return
	}
}

func (c *CacheFile) ClearDNSCache() error {
	c.dnsCacheWriteAccess.Lock()
	defer c.dnsCacheWriteAccess.Unlock()
	c.saveDNSCacheAccess.Lock()
	clear(c.saveDNSCache)
	c.saveDNSCacheAccess.Unlock()
	return c.batch(func(tx *bbolt.Tx) error {
		if bucket := c.bucket(tx, bucketDNSCacheInfo); bucket != nil {
			if c.cacheID == nil {
				if err := tx.DeleteBucket(bucketDNSCacheInfo); err != nil {
					return err
				}
			} else {
				if err := tx.Bucket(c.cacheID).DeleteBucket(bucketDNSCacheInfo); err != nil {
					return err
				}
			}
		}
		if c.cacheID == nil {
			bucket := tx.Bucket(bucketDNSCache)
			if bucket == nil {
				return nil
			}
			return tx.DeleteBucket(bucketDNSCache)
		}
		bucket := tx.Bucket(c.cacheID)
		if bucket == nil || bucket.Bucket(bucketDNSCache) == nil {
			return nil
		}
		return bucket.DeleteBucket(bucketDNSCache)
	})
}

func (c *CacheFile) loopCacheCleanup(interval time.Duration, cleanupFunc func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			cleanupFunc()
		}
	}
}

func (c *CacheFile) cleanupDNSCache() {
	c.dnsCacheWriteAccess.Lock()
	defer c.dnsCacheWriteAccess.Unlock()
	now := time.Now()
	c.saveDNSCacheAccess.Lock()
	for key, entry := range c.saveDNSCache {
		if !c.disableExpire && now.After(entry.expireAt.Add(c.optimisticTimeout)) {
			delete(c.saveDNSCache, key)
		}
	}
	c.saveDNSCacheAccess.Unlock()
	err := c.batch(func(tx *bbolt.Tx) error {
		bucket := c.bucket(tx, bucketDNSCache)
		if bucket == nil {
			if c.cacheID == nil {
				if tx.Bucket(bucketDNSCacheInfo) != nil {
					return tx.DeleteBucket(bucketDNSCacheInfo)
				}
			} else if root := tx.Bucket(c.cacheID); root != nil && root.Bucket(bucketDNSCacheInfo) != nil {
				return root.DeleteBucket(bucketDNSCacheInfo)
			}
			return nil
		}
		var emptyTransports [][]byte
		err := bucket.ForEachBucket(func(transportName []byte) error {
			transportBucket := bucket.Bucket(transportName)
			if transportBucket == nil {
				return nil
			}
			var expiredKeys [][]byte
			err := transportBucket.ForEach(func(key, value []byte) error {
				if len(value) < 8 {
					expiredKeys = append(expiredKeys, append([]byte(nil), key...))
					return nil
				}
				if c.disableExpire {
					return nil
				}
				expireAt := time.Unix(int64(binary.BigEndian.Uint64(value[:8])), 0)
				if now.After(expireAt.Add(c.optimisticTimeout)) {
					expiredKeys = append(expiredKeys, append([]byte(nil), key...))
				}
				return nil
			})
			if err != nil {
				return err
			}
			for _, key := range expiredKeys {
				err = transportBucket.Delete(key)
				if infos := c.bucket(tx, bucketDNSCacheInfo); infos != nil {
					if infoBucket := infos.Bucket(transportName); infoBucket != nil {
						if deleteErr := infoBucket.Delete(key); deleteErr != nil {
							return deleteErr
						}
					}
				}
				if err != nil {
					return err
				}
			}
			first, _ := transportBucket.Cursor().First()
			if first == nil {
				emptyTransports = append(emptyTransports, append([]byte(nil), transportName...))
			}
			return nil
		})
		if err != nil {
			return err
		}
		if infos := c.bucket(tx, bucketDNSCacheInfo); infos != nil {
			var orphanBuckets [][]byte
			if err := infos.ForEachBucket(func(name []byte) error {
				answers := bucket.Bucket(name)
				if answers == nil {
					orphanBuckets = append(orphanBuckets, append([]byte(nil), name...))
					return nil
				}
				metadata := infos.Bucket(name)
				var orphanKeys [][]byte
				if err := metadata.ForEach(func(key, value []byte) error {
					if answers.Get(key) == nil {
						orphanKeys = append(orphanKeys, append([]byte(nil), key...))
					}
					return nil
				}); err != nil {
					return err
				}
				for _, key := range orphanKeys {
					if err := metadata.Delete(key); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
			for _, name := range orphanBuckets {
				if err := infos.DeleteBucket(name); err != nil {
					return err
				}
			}
		}
		for _, name := range emptyTransports {
			err = bucket.DeleteBucket(name)
			if infos := c.bucket(tx, bucketDNSCacheInfo); infos != nil && infos.Bucket(name) != nil {
				if deleteErr := infos.DeleteBucket(name); deleteErr != nil {
					return deleteErr
				}
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		c.logger.Warn("cleanup DNS cache: ", err)
	}
}

func (c *CacheFile) clearRDRC() {
	if err := c.ClearRDRC(); err != nil {
		c.logger.Warn("clear RDRC: ", err)
	}
}

func (c *CacheFile) ClearRDRC() error {
	c.rdrcWriteAccess.Lock()
	defer c.rdrcWriteAccess.Unlock()
	c.saveRDRCAccess.Lock()
	c.rdrcGeneration++
	clear(c.saveRDRC)
	c.saveRDRCAccess.Unlock()
	return c.batch(func(tx *bbolt.Tx) error {
		if c.cacheID == nil {
			if tx.Bucket(bucketRDRC) == nil {
				return nil
			}
			return tx.DeleteBucket(bucketRDRC)
		}
		bucket := tx.Bucket(c.cacheID)
		if bucket == nil || bucket.Bucket(bucketRDRC) == nil {
			return nil
		}
		return bucket.DeleteBucket(bucketRDRC)
	})
}

func (c *CacheFile) cleanupRDRC() {
	c.rdrcWriteAccess.Lock()
	defer c.rdrcWriteAccess.Unlock()
	now := time.Now()
	err := c.batch(func(tx *bbolt.Tx) error {
		bucket := c.bucket(tx, bucketRDRC)
		if bucket == nil {
			return nil
		}
		var emptyTransports [][]byte
		err := bucket.ForEachBucket(func(transportName []byte) error {
			transportBucket := bucket.Bucket(transportName)
			if transportBucket == nil {
				return nil
			}
			var expiredKeys [][]byte
			err := transportBucket.ForEach(func(key, value []byte) error {
				if len(value) < 8 {
					expiredKeys = append(expiredKeys, append([]byte(nil), key...))
					return nil
				}
				expiresAt := time.Unix(int64(binary.BigEndian.Uint64(value)), 0)
				if now.After(expiresAt) {
					expiredKeys = append(expiredKeys, append([]byte(nil), key...))
				}
				return nil
			})
			if err != nil {
				return err
			}
			for _, key := range expiredKeys {
				err = transportBucket.Delete(key)
				if err != nil {
					return err
				}
			}
			first, _ := transportBucket.Cursor().First()
			if first == nil {
				emptyTransports = append(emptyTransports, append([]byte(nil), transportName...))
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, name := range emptyTransports {
			err = bucket.DeleteBucket(name)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		c.logger.Warn("cleanup RDRC: ", err)
	}
}
