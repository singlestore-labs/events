package events2

import (
	"math/big"
	"strings"

	sq "github.com/Masterminds/squirrel"
)

const (
	defaultCatchUpBuckets = 8
	maxCatchUpBuckets     = 100
)

// SetCatchUpBuckets sets how many id ranges a catch-up pass splits
// eventsOutgoing into. Values below 1 are stored as 1, which turns bucketing
// off. Values above 100 are stored as 100. The default is 8.
//
// More buckets means more overhead and less lock contention. With more than
// one pod, 8 is a good minimum, and the count should be about the number of
// pods, up to 100. The stride is a prime greater than 100, chosen once in
// New, so a count above 100 could share a factor with the stride and the
// walk would repeat one bucket.
//
// Call this before catch-up starts. It is not goroutine-safe, and there is
// no reason to change the count once catch-up is running. Use a longer delay
// between catch-up passes when more pods are polling.
func (c *Connection[TX, DB]) SetCatchUpBuckets(n int) {
	if n < 1 {
		n = 1
	} else if n > maxCatchUpBuckets {
		n = maxCatchUpBuckets
	}
	c.catchUpBuckets = n
}

func applyBucketBounds(sb sq.SelectBuilder, bucket, count int) sq.SelectBuilder {
	if count <= 1 {
		return sb
	}
	low, high, hasHigh := bucketBounds(bucket, count)
	sb = sb.Where(sq.GtOrEq{"id": low})
	if hasHigh {
		sb = sb.Where(sq.Lt{"id": high})
	}
	return sb
}

// bucketBounds splits the 16-byte id space into count contiguous ranges.
// Bucket b of n covers [floor(b * 2^128 / n), floor((b+1) * 2^128 / n)).
// Ranges tile every possible id, so shrinking the count leaves nothing behind.
// The last bucket has no upper bound.
func bucketBounds(bucket, count int) (low, high []byte, hasHigh bool) {
	span := new(big.Int).Lsh(big.NewInt(1), 128)
	n := big.NewInt(int64(count))
	low = idBound(new(big.Int).Div(new(big.Int).Mul(big.NewInt(int64(bucket)), span), n))
	if bucket >= count-1 {
		return low, nil, false
	}
	high = idBound(new(big.Int).Div(new(big.Int).Mul(big.NewInt(int64(bucket+1)), span), n))
	return low, high, true
}

func idBound(i *big.Int) []byte {
	raw := i.Bytes()
	if len(raw) > 16 {
		raw = raw[len(raw)-16:]
	}
	out := make([]byte, 16)
	copy(out[16-len(raw):], raw)
	return out
}

// catchUpBucketCountSQL counts eligible rows in each id range and returns
// those counts as one JSON array. A zero entry means that bucket can be
// skipped. The last bucket has no upper bound.
func catchUpBucketCountSQL(count int) (string, []any) {
	parts := make([]string, count)
	args := make([]any, 0, count*2)
	for bucket := 0; bucket < count; bucket++ {
		low, high, hasHigh := bucketBounds(bucket, count)
		if hasHigh {
			parts[bucket] = "CAST(COALESCE(SUM(CASE WHEN id >= ? AND id < ? THEN 1 ELSE 0 END), 0) AS SIGNED)"
			args = append(args, low, high)
		} else {
			parts[bucket] = "CAST(COALESCE(SUM(CASE WHEN id >= ? THEN 1 ELSE 0 END), 0) AS SIGNED)"
			args = append(args, low)
		}
	}
	q := "SELECT JSON_BUILD_ARRAY(" + strings.Join(parts, ", ") + ") FROM eventsOutgoing WHERE sendAfter <= NOW(6)"
	return q, args
}

// bucketForStep returns (offset + step*stride) % count. offset and stride
// are chosen once per process, so each pod starts in a different bucket and
// walks the rest in a different order. SingleStore has no SKIP LOCKED, and
// that spread is what keeps catch-up from locking the same rows.
func bucketForStep(step, stride, offset, count int) int {
	if count <= 1 {
		return 0
	}
	return int((int64(offset) + int64(step)*int64(stride)) % int64(count))
}

// primesAtLeast100 is the first 300 primes greater than 100. A stride chosen
// from this list stays coprime to any smaller bucket count, so it never has
// to change.
var primesAtLeast100 = []int{
	101, 103, 107, 109, 113, 127, 131, 137, 139, 149,
	151, 157, 163, 167, 173, 179, 181, 191, 193, 197,
	199, 211, 223, 227, 229, 233, 239, 241, 251, 257,
	263, 269, 271, 277, 281, 283, 293, 307, 311, 313,
	317, 331, 337, 347, 349, 353, 359, 367, 373, 379,
	383, 389, 397, 401, 409, 419, 421, 431, 433, 439,
	443, 449, 457, 461, 463, 467, 479, 487, 491, 499,
	503, 509, 521, 523, 541, 547, 557, 563, 569, 571,
	577, 587, 593, 599, 601, 607, 613, 617, 619, 631,
	641, 643, 647, 653, 659, 661, 673, 677, 683, 691,
	701, 709, 719, 727, 733, 739, 743, 751, 757, 761,
	769, 773, 787, 797, 809, 811, 821, 823, 827, 829,
	839, 853, 857, 859, 863, 877, 881, 883, 887, 907,
	911, 919, 929, 937, 941, 947, 953, 967, 971, 977,
	983, 991, 997, 1009, 1013, 1019, 1021, 1031, 1033, 1039,
	1049, 1051, 1061, 1063, 1069, 1087, 1091, 1093, 1097, 1103,
	1109, 1117, 1123, 1129, 1151, 1153, 1163, 1171, 1181, 1187,
	1193, 1201, 1213, 1217, 1223, 1229, 1231, 1237, 1249, 1259,
	1277, 1279, 1283, 1289, 1291, 1297, 1301, 1303, 1307, 1319,
	1321, 1327, 1361, 1367, 1373, 1381, 1399, 1409, 1423, 1427,
	1429, 1433, 1439, 1447, 1451, 1453, 1459, 1471, 1481, 1483,
	1487, 1489, 1493, 1499, 1511, 1523, 1531, 1543, 1549, 1553,
	1559, 1567, 1571, 1579, 1583, 1597, 1601, 1607, 1609, 1613,
	1619, 1621, 1627, 1637, 1657, 1663, 1667, 1669, 1693, 1697,
	1699, 1709, 1721, 1723, 1733, 1741, 1747, 1753, 1759, 1777,
	1783, 1787, 1789, 1801, 1811, 1823, 1831, 1847, 1861, 1867,
	1871, 1873, 1877, 1879, 1889, 1901, 1907, 1913, 1931, 1933,
	1949, 1951, 1973, 1979, 1987, 1993, 1997, 1999, 2003, 2011,
	2017, 2027, 2029, 2039, 2053, 2063, 2069, 2081, 2083, 2087,
	2089, 2099, 2111, 2113, 2129, 2131, 2137, 2141, 2143, 2153,
}
