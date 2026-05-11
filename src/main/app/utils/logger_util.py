import logging
import socket
import logstash

# THINGS YOU MIGHT WANT TO CUSTOMIZE

CONSOLE_LEVEL = logging.DEBUG
CONSOLE_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
DATE_FORMAT = '%Y-%m-%d %H:%M:%S%z'
host = None
port = None
version = None


class HostLogger(logging.Logger):
    """Adds the host name to each log statement."""

    def _log(self, level, msg, args, exc_info=None, extra=None, stack_info=False):
        if extra is None:
            extra = {}
        extra['host'] = socket.gethostname()
        super()._log(level, msg, args, exc_info, extra, stack_info)


def config_logstash(logstash_config):
    global host
    global port
    global version
    host = logstash_config['host']
    port = logstash_config['port']
    version = logstash_config['version']


def get_logger(name: str) -> logging.Logger:
    # Create a custom logger
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    # Create the console logging
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.ERROR)
    console_format = logging.Formatter(
        fmt=CONSOLE_FORMAT,
        datefmt=DATE_FORMAT
    )
    console_handler.setFormatter(console_format)
    logger.addHandler(console_handler)

    # Create the logstash logging
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.addHandler(logstash.TCPLogstashHandler(host, port, version=version))

    return logger


def get_config_logger(name: str) -> logging.Logger:
    # Create a custom logger
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    # Create the console logging
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.ERROR)
    console_format = logging.Formatter(
        fmt=CONSOLE_FORMAT,
        datefmt=DATE_FORMAT
    )
    console_handler.setFormatter(console_format)
    logger.addHandler(console_handler)
    return logger


def _init_module():
    logging.setLoggerClass(HostLogger)

    # Change the root level to lowest
    logging.getLogger().setLevel(logging.ERROR)


_init_module()
