//-----------------------------------------------------------------------------
// MurmurHash3
//
// @see https://en.wikipedia.org/wiki/MurmurHash
//
#include <inttypes.h>
#include <string.h>

#ifndef __MURMUR_HASH3_C
#define __MURMUR_HASH3_C

static inline uint32_t
MurmurHash3_scramble (uint32_t _k)
{
	_k *= 0xcc9e2d51;
	_k = (_k << 15) | (_k >> 17);
	_k *= 0x1b873593;

	return _k;
}

static inline uint32_t
MurmurHash3 (const void* _key, int _len, uint32_t _seed)
{
	const uint8_t* data = (const uint8_t*)_key;

	uint32_t h = _seed;
	uint32_t k;

	//
	// Read in groups of 4
	//
	for (int i = _len >> 2; i; --i)
	{
		//
		// Here is a source of differing results across endiannesses.
		// A swap here has no effects on hash properties though
		//
		memcpy (&k, data, sizeof (uint32_t));

		h ^= MurmurHash3_scramble (k);
		h = (h << 13) | (h >> 19);
		h = h*5 + 0xe6546b64;

		data += sizeof (uint32_t);
	}

	//
	// Read the rest
	//
	k = 0;
	for (int i = _len&3; i; --i)
	{
		k <<= 8;
		k |= data[i - 1];
	}

	//
	// A swap is *not* necessary here because the preceding loop already
	// places the low bytes in the low places according to whatever endianness
	// we use. Swaps only apply when the memory is copied in a chunk
	//
	h ^= MurmurHash3_scramble (k);

	//
	// Finalize
	//
	h ^= _len;
	h ^= h >> 16;
	h *= 0x85ebca6b;
	h ^= h >> 13;
	h *= 0xc2b2ae35;
	h ^= h >> 16;

	return h;
}

#endif
