FROM nginxinc/nginx-unprivileged:1.27.4-alpine AS builder
USER root
RUN apk add --no-cache gcc make musl-dev linux-headers pcre2-dev zlib-dev openssl-dev
COPY nginx-1.27.4.tar.gz /
RUN echo '294816f879b300e621fa4edd5353dd1ec00badb056399eceb30de7db64b753b2  /nginx-1.27.4.tar.gz' | sha256sum -c - && cd / && tar -xzf nginx-1.27.4.tar.gz
WORKDIR /nginx-1.27.4
RUN args=$(nginx -V 2>&1 | sed -n 's/^configure arguments: //p') && test -n "$args" && eval "./configure $args"
COPY p4_clock.h src/http/
RUN sed -i '/^#include <ngx_http.h>/a #include "p4_clock.h"' src/http/ngx_http_upstream.c && sed -i '/n = src->recv(src, b->last, size);/a\            if (!from_upstream && n > 0) { p4_received(r, b->last, n); }' src/http/ngx_http_upstream.c && make -j8 && strip objs/nginx
FROM nginxinc/nginx-unprivileged:1.27.4-alpine
COPY --from=builder /nginx-1.27.4/objs/nginx /usr/sbin/nginx
RUN nginx -V
