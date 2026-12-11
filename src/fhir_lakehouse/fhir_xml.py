"""Optional XML helpers. JSON is the default production path."""
import xml.etree.ElementTree as ET

def parse_fhir_xml(xml_text):
    root = ET.fromstring(xml_text)
    return {"resource_type": root.tag.split("}")[-1], "id": root.attrib.get("id")}
