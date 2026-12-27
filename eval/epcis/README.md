# Chiang Rai EPCIS fixture

This fixture is a farm-to-retail sample for Chiang Rai coffee and tea. Identifiers
are GS1 Digital Link URIs. GTIN, GLN, and SSCC values are sample keys with valid
check digits; they are not issued GS1 Company Prefixes.

## Mapping

`Kylix.Ontology.EpcisMapping.to_triples/1` turns each event into triples:

| Event field | Triple |
| --- | --- |
| `eventID` | subject of every event triple |
| `type` | `{eventID} rdf:type epcis:{type}` |
| `eventTime` | `{eventID} epcis:eventTime {value}` |
| `eventTimeZoneOffset` | `{eventID} epcis:eventTimeZoneOffset {value}` |
| `action` | `{eventID} epcis:action {ADD\|OBSERVE\|DELETE}` |
| `bizStep` | `{eventID} epcis:bizStep cbv:BizStep-{name}` |
| `disposition` | `{eventID} epcis:disposition cbv:Disp-{name}` |
| `readPoint` / `bizLocation` | `{eventID} epcis:readPoint\|bizLocation {URI}` |
| `epcList` / `childEPCs` / `inputEPCList` / `outputEPCList` | one triple per identifier |
| `inputQuantityList` / `outputQuantityList` | `{eventID} epcis:inputQuantityList\|outputQuantityList {epcClass}`; optional `{epcClass} epcis:quantity {value}` and `{epcClass} epcis:uom {code}` |
| `parentID` / `transformationID` | `{eventID} epcis:parentID\|transformationID {URI}` |
| `bizTransactionList` | `{eventID} epcis:bizTransactionList {id}` and `{id} epcis:bizTransactionType cbv:BTT-{type}` |
| `sourceList` / `destinationList` | `{eventID} epcis:sourceList\|destinationList {id}` and `{id} epcis:sourceOrDestinationType cbv:SDT-{type}` |

Master data uses GS1 Web Vocabulary terms: `gs1:Product`, `gs1:gtin`,
`gs1:productName`, `gs1:Place`, `gs1:globalLocationNumber`,
`gs1:physicalLocationName`.

The traced retail pack is
`https://id.gs1.org/01/08850001234025/21/CR-R-001`. Because the SPARQL subset
has no `UNION` or `ORDER BY`, `trace-item` and `current-disposition` follow that
pack through ObjectEvents that list it in `epcis:epcList`. The current
disposition is the row with the latest `eventTime` (`retail_sold` at
`2026-01-18T07:20:00Z`).

Invalid events in `chiang-rai.json` must be rejected by mapping or by the
EPCIS/CBV and GS1 Web profiles.
