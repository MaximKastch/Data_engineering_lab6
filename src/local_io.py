"""Совместимость стандартных file:/// URI и пробелов с PyIceberg 0.10 на Windows."""
import os
from urllib.parse import urlparse
from urllib.request import url2pathname

from pyiceberg.io.pyarrow import PyArrowFileIO


class LocalArrowFileIO(PyArrowFileIO):
    @staticmethod
    def parse_location(location, properties=None):
        properties = properties or {}
        uri = urlparse(location)
        if uri.scheme == "file":
            path = uri.path if uri.netloc in ("", "localhost") else "//" + uri.netloc + uri.path
            # url2pathname снимает / перед C: и декодирует %20 ровно один раз.
            return "file", "", url2pathname(path)
        if os.name == "nt" and len(location) >= 2 and location[1] == ":":
            return "file", "", os.path.abspath(location)
        return PyArrowFileIO.parse_location(location, properties)
