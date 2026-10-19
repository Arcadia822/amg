#!/usr/bin/env python3
"""Derive monochrome and small-size assets from the single canonical Logo."""
from pathlib import Path
from copy import deepcopy
import xml.etree.ElementTree as ET

root = Path(__file__).resolve().parent.parent / 'web/brand'
ns = 'http://www.w3.org/2000/svg'
ET.register_namespace('', ns)
source = ET.parse(root / 'amg-mark.svg').getroot()
for name, mono in [('amg-mark-micro.svg', False), ('amg-mark-mono.svg', True), ('amg-mark-micro-mono.svg', True)]:
    svg = deepcopy(source)
    if mono:
        defs = svg.find(f'{{{ns}}}defs')
        for gradient in list(defs):
            if gradient.tag == f'{{{ns}}}linearGradient':
                defs.remove(gradient)
        for element in svg.iter():
            for attr in ('fill', 'stroke'):
                if element.get(attr, '').startswith('url('):
                    element.set(attr, 'currentColor')
    ET.ElementTree(svg).write(root / name, encoding='unicode')
