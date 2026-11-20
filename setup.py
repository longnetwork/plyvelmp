#! /usr/bin/env python3
# -*- coding: utf-8 -*-

from setuptools import setup


setup(
    name='plyvelmp',
    version='2.21',
    description='Support for connections to the same leveldb from different processes',
    
    author='Steep Pepper',
    author_email='steephairy@gmail.com',
    url='https://github.com/longnetwork/plyvelmp',

    python_requires=">=3.11",

    package_dir={
        'plyvelmp': '.',
    },

    packages=['plyvelmp',],

    
    install_requires=[
        'plyvel>=1.5.1; platform_system == "Linux"',
        'plyvel-ci>=1.5.1; platform_system == "Windows"',
    ],

)
