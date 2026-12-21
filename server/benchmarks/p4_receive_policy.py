"""Shared constraints for the one-variable gateway comparison."""


def valid_receive(config):
    if __package__:
        from .p4_ack_overlap import valid_config
    else:
        from p4_ack_overlap import valid_config
    return (type(config.get("receive_buffer")) is bool and valid_config(config)
            and config.get("ack_overlap") is False and config.get("audit_stride") == 1
            and config.get("fetch") == "drain" and config.get("buffer_ms") == 5
            and config.get("runs") == (1 if config.get("restore") else 8)
            and (config.get("restore") or config.get("interval_ms") == 16))
