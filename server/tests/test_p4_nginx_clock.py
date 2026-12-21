import pytest

from server.benchmarks.p4_nginx_clock import _matched, arrival_times


def test_coalesced_frames_and_extended_lengths(tmp_path):
    path = tmp_path / "input.clock"
    path.write_bytes(b"131 1000000000\n265 1000000000\n65808 2000000000\n131358 2500000000\n")
    assert list(arrival_times(path, [125, 126, 65535, 65536])) == [1, 1, 2, 2.5]


@pytest.mark.parametrize("data, sizes", [
    (b"7 1\n", [2]), (b"7 2\n14 1\n", [1, 1]), (b"7 1\n", [1, 1]),
    (b"7 1\n14 2\n", [1]), (b"7 1\nincomplete\n", [1]), (b"7 0\n", [1]),
    (b"7 10", [1]), (b"unexpected-frame\n", [1]), (b"7 1\n", [True]),
    (b"6 1\n", [-1]), (b"", [16777217]),
])
def test_trace_must_match_every_frame(tmp_path, data, sizes):
    path = tmp_path / "input.clock"
    path.write_bytes(data)
    with pytest.raises(ValueError):
        list(arrival_times(path, sizes))


def test_nginx_clock_must_be_inside_each_frames_own_interval(tmp_path):
    path = tmp_path / "input.clock"
    path.write_bytes(b"7 2000000000\n")
    row = dict(frame_bytes=1, sent=1.999, ingress_ms=2.)
    assert list(_matched([row], path))[0][1] == pytest.approx(1.)
    for sent in (1.997, 2.001, float("nan")):
        with pytest.raises(ValueError):
            list(_matched([dict(row, sent=sent)], path))
