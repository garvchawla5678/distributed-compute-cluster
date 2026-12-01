#ifndef HASH_H
#define HASH_H

#include <stddef.h>
#include <stdint.h>

#define HASH_HEX_LEN 64
int hash_bytes_hex(const void *data, size_t len, char out_hex[65]);
int hash_file_hex(const char *path, char out_hex[65], uint64_t *out_size);

#endif
