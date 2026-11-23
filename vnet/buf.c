#include "vnet.h"
#include <stdlib.h>
#include <string.h>

void buf_init(buf_t *b) { b->data = NULL; b->len = 0; b->cap = 0; }

void buf_free(buf_t *b) { free(b->data); b->data = NULL; b->len = b->cap = 0; }

void buf_ensure(buf_t *b, size_t extra) {
    size_t need = b->len + extra;
    if (need <= b->cap) return;
    size_t nc = b->cap ? b->cap : 256;
    while (nc < need) nc *= 2;
    b->data = (uint8_t *)realloc(b->data, nc);
    b->cap = nc;
}

void buf_push(buf_t *b, const uint8_t *p, size_t n) {
    buf_ensure(b, n);
    memcpy(b->data + b->len, p, n);
    b->len += n;
}

void buf_u8(buf_t *b, uint8_t v) { buf_ensure(b, 1); b->data[b->len++] = v; }
void buf_u16(buf_t *b, uint16_t v) { buf_ensure(b, 2); b->data[b->len++] = v & 0xff; b->data[b->len++] = (v >> 8) & 0xff; }
void buf_u32(buf_t *b, uint32_t v) { buf_ensure(b, 4); for (int i = 0; i < 4; i++) b->data[b->len++] = (v >> (8 * (3 - i))) & 0xff; }

void buf_fill(buf_t *b, uint8_t v, size_t n) {
    buf_ensure(b, n);
    memset(b->data + b->len, v, n);
    b->len += n;
}