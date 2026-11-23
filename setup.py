import os
from setuptools import setup, Extension

SRC = os.path.join(os.path.dirname(__file__), "vnet", "_core.c")

ext = Extension(
    "vnet._core",
    sources=[SRC],
    extra_compile_args=["-O3", "-Wall", "-Wextra", "-std=c11"],
    libraries=[],
)

setup(
    ext_modules=[ext],
)