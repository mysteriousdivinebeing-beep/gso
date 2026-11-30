/*
 * vnet._core -- C extension implementing non-blocking frame TX/RX helpers.
 *
 * Two classes are provided:
 *
 *   TXHelper(sock)                 -- queue bytes, flush() them to a SOCK_STREAM
 *   RXHelper(sock, output, framing) -- recv() frames from a SOCK_STREAM and
 *                                       write() them to a TUN file descriptor
 *
 * Conventions / assumptions (see also the module docstring):
 *   - All length prefixes and IP header fields are network byte order (big endian).
 *   - Sockets and the TUN fd may be non-blocking; EAGAIN/EWOULDBLOCK is handled
 *     cleanly and EINTR is retried.
 *   - The GIL is released around sendmsg()/recv()/write().
 *   - TX uses a growable ring buffer.  push() copies the caller's bytes into the
 *     ring exactly once (a ring buffer must own its storage so that queued data
 *     stays valid even if the caller mutates a bytearray/memoryview afterwards);
 *     flush() then gathers the ring contents into an iovec and sends them with
 *     sendmsg() without any further copy.  The ring grows on demand up to a
 *     fixed maximum (VNET_TX_MAXCAP); pushing beyond that raises EAGAIN.
 *   - sendmsg() is issued with MSG_NOSIGNAL (when available) so a peer that has
 *     gone away surfaces as EPIPE instead of killing the process with SIGPIPE.
 *   - RX supports both IPv4 and IPv6 when framing is disabled.
 *   - drain() returns the number of *payload* bytes written to the TUN fd
 *     (framing=True: the bytes after the 2-byte prefix; framing=False: the whole
 *     IP packet).  A partial write() to the TUN fd is treated as fatal.
 */

#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <errno.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/uio.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* Default upper bound for the TX ring buffer (16 MiB). */
#define VNET_TX_MAXCAP ((size_t)16 * 1024 * 1024)

/* Size of the temporary buffer used by RXHelper::drain() for recv(). */
#define VNET_RX_CHUNK 65536

/* ================================================================== */
/* Helpers                                                            */
/* ================================================================== */

/* Set an OSError from an explicit errno value (PyErr_SetFromErrno reads the
 * current errno, which may have been clobbered after re-acquiring the GIL). */
static void
vnet_set_oserror(int e)
{
    errno = e;
    PyErr_SetFromErrno(PyExc_OSError);
}

/*
 * Validate that `sock` is a socket-like object with a non-negative fd and
 * (optionally) that it is SOCK_STREAM.  On success stores the fd in *out_fd
 * and returns 0; on failure sets a TypeError and returns -1.
 */
static int
vnet_get_stream_fd(PyObject *sock, int *out_fd)
{
    PyObject *r;
    long fd;
    int type = 0;
    socklen_t tlen = sizeof(type);

    if (sock == NULL || !PyObject_HasAttrString(sock, "fileno")) {
        PyErr_SetString(PyExc_TypeError,
                        "sock must be a socket object with a fileno() method");
        return -1;
    }

    r = PyObject_CallMethod(sock, "fileno", NULL);
    if (r == NULL) {
        PyErr_Clear();
        PyErr_SetString(PyExc_TypeError,
                        "sock.fileno() failed; not a valid socket object");
        return -1;
    }
    fd = PyLong_AsLong(r);
    Py_DECREF(r);
    if (fd == -1 && PyErr_Occurred()) {
        PyErr_Clear();
        PyErr_SetString(PyExc_TypeError,
                        "sock.fileno() did not return an integer");
        return -1;
    }
    if (fd < 0) {
        PyErr_SetString(PyExc_TypeError,
                        "sock has a negative file descriptor (closed?)");
        return -1;
    }

    /* Confirm it really is a stream socket. */
    if (getsockopt((int)fd, SOL_SOCKET, SO_TYPE, &type, &tlen) != 0 ||
        type != SOCK_STREAM) {
        PyErr_SetString(PyExc_TypeError,
                        "sock is not a valid SOCK_STREAM socket");
        return -1;
    }

    *out_fd = (int)fd;
    return 0;
}

/* ================================================================== */
/* TXHelper                                                           */
/* ================================================================== */

typedef struct {
    PyObject_HEAD
    PyObject *sock;     /* strong reference, keeps the fd alive */
    int       fd;
    uint8_t  *data;     /* ring storage */
    size_t    cap;      /* allocated bytes */
    size_t    head;     /* index of first queued byte */
    size_t    len;      /* number of queued bytes */
    size_t    maxcap;   /* hard upper bound */
} TXHelperObject;

static void
tx_cleanup(TXHelperObject *o)
{
    if (o->sock) {
        Py_DECREF(o->sock);
        o->sock = NULL;
    }
    free(o->data);
    o->data = NULL;
    o->cap = o->head = o->len = 0;
    o->fd = -1;
}

/* Ensure room for `extra` more bytes.  Returns 0 on success, -1 on error
 * (errno = EAGAIN if the ring would exceed maxcap, ENOMEM on alloc failure). */
static int
tx_reserve(TXHelperObject *o, size_t extra)
{
    size_t need, nc;
    uint8_t *nd;

    if (extra > o->maxcap)
        return (errno = EAGAIN, -1);
    need = o->len + extra;
    if (need > o->maxcap)
        return (errno = EAGAIN, -1);
    if (need <= o->cap)
        return 0;

    /* Linearise before growing so head can be reset to 0. */
    if (o->head > 0) {
        memmove(o->data, o->data + o->head, o->len);
        o->head = 0;
    }

    nc = o->cap ? o->cap : 4096;
    while (nc < need)
        nc *= 2;
    if (nc > o->maxcap)
        nc = o->maxcap;

    nd = (uint8_t *)realloc(o->data, nc);
    if (nd == NULL) {
        errno = ENOMEM;
        return -1;
    }
    o->data = nd;
    o->cap = nc;
    return 0;
}

static PyObject *
TXHelper_new(PyTypeObject *type, PyObject *args, PyObject *kwds)
{
    (void)args; (void)kwds;
    TXHelperObject *o = (TXHelperObject *)type->tp_alloc(type, 0);
    if (o) {
        o->sock = NULL;
        o->fd = -1;
        o->data = NULL;
        o->cap = o->head = o->len = 0;
        o->maxcap = VNET_TX_MAXCAP;
    }
    return (PyObject *)o;
}

static int
TXHelper_init(TXHelperObject *o, PyObject *args, PyObject *kwds)
{
    static char *kwlist[] = {"sock", NULL};
    PyObject *sock;
    int fd;

    /* Allow __init__ to be called twice: drop any previous state first. */
    tx_cleanup(o);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "O:TXHelper", kwlist, &sock))
        return -1;

    if (vnet_get_stream_fd(sock, &fd) < 0)
        return -1;

    Py_INCREF(sock);
    o->sock = sock;
    o->fd = fd;
    o->maxcap = VNET_TX_MAXCAP;
    return 0;
}

static void
TXHelper_dealloc(TXHelperObject *o)
{
    tx_cleanup(o);
    Py_TYPE(o)->tp_free((PyObject *)o);
}

static PyObject *
TXHelper_close(TXHelperObject *o, PyObject *Py_UNUSED(ignored))
{
    tx_cleanup(o);
    Py_RETURN_NONE;
}

static PyObject *
TXHelper_push(TXHelperObject *o, PyObject *data)
{
    Py_buffer view;
    size_t n, tail, c1;
    const uint8_t *src;

    if (o->fd < 0) {
        PyErr_SetString(PyExc_OSError, "TXHelper is closed");
        return NULL;
    }

    if (PyObject_GetBuffer(data, &view, PyBUF_SIMPLE) < 0) {
        if (PyErr_ExceptionMatches(PyExc_BufferError)) {
            PyErr_Clear();
            PyErr_SetString(PyExc_TypeError,
                            "data must be a C-contiguous byte-like object");
        }
        return NULL;
    }

    n = (size_t)view.len;
    src = (const uint8_t *)view.buf;

    if (n == 0) {
        PyBuffer_Release(&view);
        Py_RETURN_NONE;
    }

    if (tx_reserve(o, n) < 0) {
        int e = errno;
        PyBuffer_Release(&view);
        if (e == EAGAIN)
            PyErr_SetString(PyExc_OSError, "TX ring buffer is full");
        else
            vnet_set_oserror(e);
        return NULL;
    }

    /* Copy into the ring, wrapping at the end if necessary. */
    tail = (o->head + o->len) % o->cap;
    c1 = o->cap - tail;
    if (n <= c1) {
        memcpy(o->data + tail, src, n);
    } else {
        memcpy(o->data + tail, src, c1);
        memcpy(o->data, src + c1, n - c1);
    }
    o->len += n;

    PyBuffer_Release(&view);
    Py_RETURN_NONE;
}

static PyObject *
TXHelper_flush(TXHelperObject *o, PyObject *Py_UNUSED(ignored))
{
    struct iovec iov[2];
    struct msghdr msg;
    size_t first;
    int niov;
    ssize_t n;
    int e;

    if (o->fd < 0) {
        PyErr_SetString(PyExc_OSError, "TXHelper is closed");
        return NULL;
    }
    if (o->len == 0)
        return PyLong_FromLong(0);

    /* Gather up to two contiguous regions (ring may wrap once). */
    first = o->cap - o->head;
    if (first > o->len)
        first = o->len;
    iov[0].iov_base = o->data + o->head;
    iov[0].iov_len = first;
    niov = 1;
    if (o->len > first) {
        iov[1].iov_base = o->data;
        iov[1].iov_len = o->len - first;
        niov = 2;
    }

    memset(&msg, 0, sizeof(msg));
    msg.msg_iov = iov;
    msg.msg_iovlen = niov;

    for (;;) {
        Py_BEGIN_ALLOW_THREADS
        n = sendmsg(o->fd, &msg, MSG_NOSIGNAL);
        e = errno;
        Py_END_ALLOW_THREADS

        if (n >= 0)
            break;
        if (e == EINTR)
            continue;
        if (e == EAGAIN || e == EWOULDBLOCK)
            return PyLong_FromLong(0);   /* would block: nothing written */
        vnet_set_oserror(e);
        return NULL;
    }

    if (n == 0) {
        /* sendmsg() returning 0 on a stream socket means the peer is gone. */
        PyErr_SetString(PyExc_OSError, "socket eof / peer disconnect");
        return NULL;
    }

    o->head = (o->head + (size_t)n) % o->cap;
    o->len -= (size_t)n;
    if (o->len == 0)
        o->head = 0;

    return PyLong_FromSsize_t(n);
}

static PyMethodDef TXHelper_methods[] = {
    {"push",  (PyCFunction)TXHelper_push,  METH_O,  "push(data) -> None"},
    {"flush", (PyCFunction)TXHelper_flush, METH_NOARGS, "flush() -> int"},
    {"close", (PyCFunction)TXHelper_close, METH_NOARGS, "close() -> None"},
    {NULL, NULL, 0, NULL}
};

static PyTypeObject TXHelperType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "vnet._core.TXHelper",
    .tp_basicsize = sizeof(TXHelperObject),
    .tp_dealloc = (destructor)TXHelper_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "TXHelper(sock): queue bytes and flush() them to a stream socket.",
    .tp_methods = TXHelper_methods,
    .tp_init = (initproc)TXHelper_init,
    .tp_new = TXHelper_new,
};

/* ================================================================== */
/* RXHelper                                                           */
/* ================================================================== */

typedef struct {
    PyObject_HEAD
    PyObject *sock;
    int       sock_fd;
    int       out_fd;
    int       framing;
    uint8_t  *buf;
    size_t    len;   /* bytes stored */
    size_t    cap;
    size_t    pos;   /* parse offset */
} RXHelperObject;

static void
rx_cleanup(RXHelperObject *o)
{
    if (o->sock) {
        Py_DECREF(o->sock);
        o->sock = NULL;
    }
    free(o->buf);
    o->buf = NULL;
    o->cap = o->len = o->pos = 0;
    o->sock_fd = -1;
    o->out_fd = -1;
}

static int
rx_append(RXHelperObject *o, const uint8_t *p, size_t n)
{
    if (o->len + n > o->cap) {
        size_t nc = o->cap ? o->cap : 8192;
        uint8_t *nb;
        while (nc < o->len + n)
            nc *= 2;
        nb = (uint8_t *)realloc(o->buf, nc);
        if (nb == NULL) {
            errno = ENOMEM;
            return -1;
        }
        o->buf = nb;
        o->cap = nc;
    }
    memcpy(o->buf + o->len, p, n);
    o->len += n;
    return 0;
}

/* Write exactly `n` bytes to the TUN fd.
 * Returns 0 on success, 1 if the fd would block (EAGAIN), -1 on fatal error
 * (errno-style OSError already set). */
static int
rx_write_all(int fd, const uint8_t *p, size_t n)
{
    size_t off = 0;
    while (off < n) {
        ssize_t w;
        int e;
        Py_BEGIN_ALLOW_THREADS
        w = write(fd, p + off, n - off);
        e = errno;
        Py_END_ALLOW_THREADS

        if (w < 0) {
            if (e == EINTR)
                continue;
            if (e == EAGAIN || e == EWOULDBLOCK)
                return 1;
            vnet_set_oserror(e);
            return -1;
        }
        if (w == 0) {
            PyErr_SetString(PyExc_OSError, "write() to TUN returned 0");
            return -1;
        }
        if ((size_t)w != n - off) {
            /* Partial write to the TUN fd is fatal. */
            PyErr_SetString(PyExc_OSError, "partial write() to TUN fd");
            return -1;
        }
        off += (size_t)w;
    }
    return 0;
}

static PyObject *
RXHelper_new(PyTypeObject *type, PyObject *args, PyObject *kwds)
{
    (void)args; (void)kwds;
    RXHelperObject *o = (RXHelperObject *)type->tp_alloc(type, 0);
    if (o) {
        o->sock = NULL;
        o->sock_fd = -1;
        o->out_fd = -1;
        o->framing = 1;
        o->buf = NULL;
        o->cap = o->len = o->pos = 0;
    }
    return (PyObject *)o;
}

static int
RXHelper_init(RXHelperObject *o, PyObject *args, PyObject *kwds)
{
    static char *kwlist[] = {"sock", "output", "framing", NULL};
    PyObject *sock;
    int output;
    int framing = 1;
    int fd;

    /* Allow __init__ to be called twice. */
    rx_cleanup(o);

    if (!PyArg_ParseTupleAndKeywords(args, kwds, "Oi|p:RXHelper", kwlist,
                                     &sock, &output, &framing))
        return -1;

    if (vnet_get_stream_fd(sock, &fd) < 0)
        return -1;

    if (output < 0) {
        PyErr_SetString(PyExc_ValueError,
                        "output must be a non-negative TUN file descriptor");
        return -1;
    }

    Py_INCREF(sock);
    o->sock = sock;
    o->sock_fd = fd;
    o->out_fd = output;
    o->framing = framing ? 1 : 0;
    return 0;
}

static void
RXHelper_dealloc(RXHelperObject *o)
{
    rx_cleanup(o);
    Py_TYPE(o)->tp_free((PyObject *)o);
}

static PyObject *
RXHelper_close(RXHelperObject *o, PyObject *Py_UNUSED(ignored))
{
    rx_cleanup(o);
    Py_RETURN_NONE;
}

/*
 * Parse and emit as many complete frames as possible from the buffered input.
 * Returns:
 *   >= 0  number of payload bytes written to the TUN fd
 *     -1  TUN fd would block (EAGAIN) -- caller returns -1 to Python
 *     -2  fatal error (OSError already set)
 */
static Py_ssize_t
rx_emit_frames(RXHelperObject *o)
{
    Py_ssize_t total = 0;

    for (;;) {
        size_t avail = o->len - o->pos;
        const uint8_t *base = o->buf + o->pos;
        size_t frame_total;
        int rc;

        if (o->framing) {
            uint16_t flen;
            if (avail < 2)
                break;                       /* need the length prefix */
            flen = (uint16_t)((base[0] << 8) | base[1]);
            frame_total = (size_t)flen + 2;
            if (avail < frame_total)
                break;                       /* wait for the rest */
            rc = rx_write_all(o->out_fd, base + 2, flen);
            if (rc != 0) {
                if (rc < 0)
                    return -2;
                return -1;                   /* EAGAIN on TUN */
            }
            total += (Py_ssize_t)flen;
            o->pos += frame_total;
        } else {
            uint8_t ver;
            if (avail < 1)
                break;
            ver = base[0] >> 4;
            if (ver == 4) {
                uint8_t ihl;
                size_t hlen;
                uint16_t tot;
                if (avail < 20)
                    break;                   /* need the fixed IPv4 header */
                ihl = base[0] & 0x0f;
                if (ihl < 5) {
                    PyErr_SetString(PyExc_OSError,
                                    "malformed IPv4 header: IHL < 5");
                    return -2;
                }
                hlen = (size_t)ihl * 4;
                if (avail < hlen)
                    break;                   /* wait for options */
                tot = (uint16_t)((base[2] << 8) | base[3]);
                if (tot < hlen) {
                    PyErr_SetString(PyExc_OSError,
                                    "malformed IPv4 header: total length < header");
                    return -2;
                }
                frame_total = tot;
                if (avail < frame_total)
                    break;                   /* wait for the payload */
                rc = rx_write_all(o->out_fd, base, frame_total);
                if (rc != 0) {
                    if (rc < 0)
                        return -2;
                    return -1;
                }
                total += (Py_ssize_t)frame_total;
                o->pos += frame_total;
            } else if (ver == 6) {
                uint16_t plen;
                if (avail < 40)
                    break;                   /* need the fixed IPv6 header */
                plen = (uint16_t)((base[4] << 8) | base[5]);
                frame_total = (size_t)plen + 40;
                if (avail < frame_total)
                    break;                   /* wait for the payload */
                rc = rx_write_all(o->out_fd, base, frame_total);
                if (rc != 0) {
                    if (rc < 0)
                        return -2;
                    return -1;
                }
                total += (Py_ssize_t)frame_total;
                o->pos += frame_total;
            } else {
                PyErr_SetString(PyExc_OSError,
                                "malformed IP packet: unsupported version");
                return -2;
            }
        }
    }
    return total;
}

static PyObject *
RXHelper_drain(RXHelperObject *o, PyObject *Py_UNUSED(ignored))
{
    uint8_t chunk[VNET_RX_CHUNK];
    Py_ssize_t emitted;

    if (o->sock_fd < 0 || o->out_fd < 0) {
        PyErr_SetString(PyExc_OSError, "RXHelper is closed");
        return NULL;
    }

    /* Read everything currently available. */
    for (;;) {
        ssize_t n;
        int e;
        Py_BEGIN_ALLOW_THREADS
        n = recv(o->sock_fd, chunk, sizeof(chunk), 0);
        e = errno;
        Py_END_ALLOW_THREADS

        if (n > 0) {
            if (rx_append(o, chunk, (size_t)n) < 0) {
                PyErr_NoMemory();
                return NULL;
            }
            continue;
        }
        if (n == 0) {
            PyErr_SetString(PyExc_OSError, "socket eof / peer disconnect");
            return NULL;
        }
        if (e == EINTR)
            continue;
        if (e == EAGAIN || e == EWOULDBLOCK)
            break;
        vnet_set_oserror(e);
        return NULL;
    }

    emitted = rx_emit_frames(o);

    /* Compact the buffer: drop consumed bytes. */
    if (o->pos > 0) {
        size_t rem = o->len - o->pos;
        if (rem > 0)
            memmove(o->buf, o->buf + o->pos, rem);
        o->len = rem;
        o->pos = 0;
    }

    if (emitted == -1)
        return PyLong_FromLong(-1);          /* TUN would block */
    if (emitted == -2)
        return NULL;                         /* OSError already set */
    if (emitted == 0) {
        /* No complete frame available. */
        errno = EAGAIN;
        vnet_set_oserror(EAGAIN);
        return NULL;
    }
    return PyLong_FromSsize_t(emitted);
}

static PyMethodDef RXHelper_methods[] = {
    {"drain", (PyCFunction)RXHelper_drain, METH_NOARGS, "drain() -> int"},
    {"close", (PyCFunction)RXHelper_close, METH_NOARGS, "close() -> None"},
    {NULL, NULL, 0, NULL}
};

static PyTypeObject RXHelperType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "vnet._core.RXHelper",
    .tp_basicsize = sizeof(RXHelperObject),
    .tp_dealloc = (destructor)RXHelper_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "RXHelper(sock, output, framing=True): receive frames and write to a TUN fd.",
    .tp_methods = RXHelper_methods,
    .tp_init = (initproc)RXHelper_init,
    .tp_new = RXHelper_new,
};

/* ================================================================== */
/* Module                                                             */
/* ================================================================== */

static PyModuleDef coremodule = {
    PyModuleDef_HEAD_INIT,
    .m_name = "vnet._core",
    .m_doc = "Non-blocking frame transmission/reception helpers (TXHelper, RXHelper).",
    .m_size = -1,
};

PyMODINIT_FUNC
PyInit__core(void)
{
    PyObject *m;

    if (PyType_Ready(&TXHelperType) < 0)
        return NULL;
    if (PyType_Ready(&RXHelperType) < 0)
        return NULL;

    m = PyModule_Create(&coremodule);
    if (m == NULL)
        return NULL;

    Py_INCREF(&TXHelperType);
    if (PyModule_AddObject(m, "TXHelper", (PyObject *)&TXHelperType) < 0) {
        Py_DECREF(&TXHelperType);
        Py_DECREF(m);
        return NULL;
    }
    Py_INCREF(&RXHelperType);
    if (PyModule_AddObject(m, "RXHelper", (PyObject *)&RXHelperType) < 0) {
        Py_DECREF(&RXHelperType);
        Py_DECREF(m);
        return NULL;
    }
    return m;
}