#!/usr/bin/env python3
"""Derive the UI motion mark from the approved static vector, without new geometry."""
from pathlib import Path
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent.parent
NS = 'http://www.w3.org/2000/svg'
ET.register_namespace('', NS)
svg = ET.parse(ROOT / 'web/brand/amg-mark.svg').getroot()
outer = ET.Element(f'{{{NS}}}g', {'class': 'orbit'})
inner = ET.Element(f'{{{NS}}}g', {'class': 'core'})
for child in list(svg):
    if child.tag == f'{{{NS}}}rect':
        svg.remove(child)
        inner.append(child)
    elif child.tag not in (f'{{{NS}}}defs', f'{{{NS}}}title'):
        svg.remove(child)
        outer.append(child)
style = ET.SubElement(svg, f'{{{NS}}}style')
style.text = '''
.orbit, .core { transform-box: view-box; transform-origin: 64px 64px; }
.orbit { animation: orbit-turn 36s linear infinite; }
.core { animation: core-turn 24s linear infinite; }
@keyframes orbit-turn { to { transform: rotate(360deg); } }
@keyframes core-turn { to { transform: rotate(-360deg); } }
@media (prefers-reduced-motion: reduce) { .orbit, .core { animation: none; } }
'''
svg.extend([outer, inner])
ET.ElementTree(svg).write(ROOT / 'web/brand/amg-mark-animated.svg', encoding='unicode')
