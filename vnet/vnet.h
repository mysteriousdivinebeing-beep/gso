#ifndef VNET_VNET_H
#define VNET_VNET_H

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

/* ------------------------------------------------------------------ */
/* VNET aggregated-packet header (12 bytes, packed).                   */
/*                                                                    */
/*   magic    : 0x564E ('V','N')                                       */
/*   version  : 1                                                      */
/*   proto    : IP protocol (6 = TCP, 17 = UDP)                        */
/*   count    : number of original segments coalesced into this packet */
/*   mss      : max segment payload size used for segmentation         */
/*   reserved : 0                                                      */
/* ------------------------------------------------------------------ */
#define VNET_MAGIC    0x564Eu
#define VNET_VERSION  1
#define VNET_HDR_SIZE 12

typedef struct __attribute__((packed)) {
    uint16_t magic;
    uint8_t  version;
    uint8_t  proto;
    uint16_t count;
    uint32_t mss;
    uint32_t reserved;
} vnet_hdr_t;

#define IP_PROTO_TCP 6
#define IP_PROTO_UDP 17

/* ------------------------------------------------------------------ */
/* Growable byte buffer.                                               */
/* ------------------------------------------------------------------ */
typedef struct {
    uint8_t *data;
    size_t    len;
    size_t    cap;
} buf_t;

void   buf_init(buf_t *b);
void   buf_free(buf_t *b);
void   buf_ensure(buf_t *b, size_t extra);
void   buf_push(buf_t *b, const uint8_t *p, size_t n);
void   buf_u8(buf_t *b, uint8_t v);
void   buf_u16(buf_t *b, uint16_t v);
void   buf_u32(buf_t *b, uint32_t v);
void   buf_fill(buf_t *b, uint8_t v, size_t n);

/* ------------------------------------------------------------------ */
/* Parsed packet view (no copy; pointers into caller buffer).          */
/* ------------------------------------------------------------------ */
typedef struct {
    int      valid;
    int      ip_version;          /* 4 or 6 */
    uint32_t src_ip[4];           /* network order, 4 words (v6) / 1 used (v4) */
    uint32_t dst_ip[4];
    uint16_t ip_total_len;        /* v4: total length field; v6: payload length */
    uint8_t  proto;               /* IP_PROTO_TCP / IP_PROTO_UDP */
    const uint8_t *ip_hdr;        /* start of IP header */
    uint16_t ip_hdr_len;
    const uint8_t *transport;     /* start of transport header */
    uint16_t transport_len;       /* transport header + payload */
    const uint8_t *payload;
    uint16_t payload_len;

    uint16_t src_port;
    uint16_t dst_port;
    uint8_t  tcp_flags;           /* for TCP */
    uint32_t tcp_seq;             /* network order */
    uint32_t tcp_ack;
    uint16_t udp_len;             /* for UDP: length field */
} parsed_pkt_t;

void parse_packet(const uint8_t *buf, size_t len, parsed_pkt_t *out);

/* ------------------------------------------------------------------ */
/* Checksums.                                                          */
/* ------------------------------------------------------------------ */
uint16_t inet_chksum(const uint8_t *data, size_t len);
uint16_t transport_chksum(const uint8_t *ip_hdr, int ip_version,
                          const uint8_t *transport, size_t transport_len);

/* ------------------------------------------------------------------ */
/* Coalescing / segmentation.                                          */
/* ------------------------------------------------------------------ */
/* coalesce: packets -> VNET-prefixed aggregated packet in *out.
   Returns 0 on success, -1 on error (sets errbuf). */
int coalesce_tcp(const uint8_t *const *pkts, const size_t *pkt_lens, size_t n,
                 buf_t *out, char *errbuf, size_t errbuf_sz);
int coalesce_udp(const uint8_t *const *pkts, const size_t *pkt_lens, size_t n,
                 buf_t *out, char *errbuf, size_t errbuf_sz);

/* segment: aggregated packet -> array of raw IP packets.
   Returns number of segments written, or -1 on error. */
int segment_tcp(const uint8_t *agg, size_t agg_len,
                uint8_t ***out_pkts, size_t **out_lens, size_t *out_n,
                char *errbuf, size_t errbuf_sz);
int segment_udp(const uint8_t *agg, size_t agg_len,
                uint8_t ***out_pkts, size_t **out_lens, size_t *out_n,
                char *errbuf, size_t errbuf_sz);

void segment_free(uint8_t **pkts, size_t *lens, size_t n);

/* ------------------------------------------------------------------ */
/* Flow manager.                                                       */
/* ------------------------------------------------------------------ */
typedef struct flow_manager flow_manager_t;

flow_manager_t *flow_manager_create(size_t max_flows, size_t max_packet_size);
void            flow_manager_destroy(flow_manager_t *fm);
int             flow_manager_push(flow_manager_t *fm,
                                const uint8_t *pkt, size_t pkt_len,
                                char *errbuf, size_t errbuf_sz);
/* Returns malloc'd array of packets; caller frees each and the arrays. */
int             flow_manager_flush(flow_manager_t *fm,
                                 uint8_t ***out_pkts, size_t **out_lens,
                                 size_t *out_n,
                                 char *errbuf, size_t errbuf_sz);
void            flow_manager_clear(flow_manager_t *fm);
size_t          flow_manager_flow_count(const flow_manager_t *fm);

#endif /* VNET_VNET_H */