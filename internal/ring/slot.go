package ring

// SlotCount is the number of Redis Cluster hash slots.
const SlotCount = 16384

// Slot returns the Redis Cluster hash slot of key (CRC16/XMODEM of the
// hash tag, mod 16384). dcache routes by the consistent-hash ring, not by
// slots, but MOVED replies carry a slot number because redis-cli -c and
// other cluster-aware clients expect one; the address is what they follow.
func Slot(key []byte) int {
	return int(crc16(HashTag(key)) % SlotCount)
}

func crc16(b []byte) uint16 {
	var crc uint16
	for _, c := range b {
		crc ^= uint16(c) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
