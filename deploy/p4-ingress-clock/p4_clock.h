/* This image is only for an isolated MarketLens benchmark gateway.
 * Observe complete client binary frames in upgraded /ingest/ requests.
 * Skip mask and payload bytes without reading them. Never alter proxy I/O. */
typedef struct {
    FILE *out;
    uint64_t total, size, skip;
    unsigned int pos, extra, control;
} p4_clock_t;

static void
p4_close(void *data)
{
    p4_clock_t *s = data;
    if (s->out) {
        if (s->pos != 0 || s->skip != 0) {
            fputs("incomplete\n", s->out);
        }
        fclose(s->out);
    }
}

static p4_clock_t *
p4_state(ngx_http_request_t *r)
{
    ngx_pool_cleanup_t *c;
    p4_clock_t *s;
    u_char *u = r->uri.data;
    size_t len = r->uri.len;
    unsigned int i;
    char name[96];

    if (len == 47 && !ngx_memcmp(u, "/lane/", 6)
        && u[6] >= '0' && u[6] <= '7') {
        u += 7;
        len -= 7;
    }
    if (len != 40 || ngx_memcmp(u, "/ingest/", 8)) {
        return NULL;
    }
    for (c = r->pool->cleanup; c; c = c->next) {
        if (c->handler == p4_close) {
            return c->data;
        }
    }
    for (i = 8; i < 40; i++) {
        if (!((u[i] >= '0' && u[i] <= '9') || (u[i] >= 'a' && u[i] <= 'f'))) {
            return NULL;
        }
    }
    c = ngx_pool_cleanup_add(r->pool, sizeof(p4_clock_t));
    if (!c) {
        return NULL;
    }
    c->handler = p4_close;
    s = c->data;
    ngx_memzero(s, sizeof(*s));
    snprintf(name, sizeof(name), "/tmp/p4-%.32s-%lu.clock",
             u + 8, (unsigned long) r->connection->number);
    s->out = fopen(name, "wx");
    return s;
}

static void
p4_received(ngx_http_request_t *r, const u_char *p, size_t n)
{
    struct timespec ts;
    p4_clock_t *s;
    unsigned int b;
    size_t step;

    if (clock_gettime(CLOCK_MONOTONIC, &ts)) {
        return;
    }
    s = p4_state(r);
    if (!s || !s->out) {
        return;
    }
    while (n) {
        if (s->skip) {
            step = ngx_min(s->skip, n);
            n -= step;
            p += step;
            s->skip -= step;
            if (!s->skip && !s->control) {
                s->total += 6 + s->extra + s->size;
                fprintf(s->out, "%llu %lld%09ld\n",
                    (unsigned long long) s->total, (long long) ts.tv_sec, ts.tv_nsec);
            }
            continue;
        }
        b = *p++;
        n--;
        if (!s->pos++) {
            if (b != 0x82 && b != 0x88 && b != 0x89 && b != 0x8a) {
                goto invalid;
            }
            s->control = (b != 0x82);
            continue;
        }
        if (s->pos == 2) {
            if (b < 128 || (s->control && b >= 254)) {
                goto invalid;
            }
            s->extra = b == 255 ? 8 : (b == 254 ? 2 : 0);
            s->size = s->extra ? 0 : (b & 127);
        } else {
            s->size = (s->size << 8) | b;
        }
        if (s->pos == 2 + s->extra) {
            if (s->size > 16777216) {
                goto invalid;
            }
            s->skip = 4 + s->size;
            s->pos = 0;
        }
    }
    return;

invalid:
    fputs("unexpected-frame\n", s->out);
    fclose(s->out);
    s->out = NULL;
}
