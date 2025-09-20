# Global AIS Vessel Presence Dataset Overview

The Global Fishing Watch (GFW) "Global AIS Vessel Presence" dataset aggregates AIS transmissions into hourly vessel-presence counts across the globe. It is now accessible via the 4Wings API for integration into mapping, analytics, or reporting workflows.

## Key Facts
- **Dataset ID:** `public-global-presence:latest`
- **Temporal coverage:** 2012 through 96 hours before the present (rolling latency).
- **Spatial resolution:** Hourly presence per grid cell; captures where and when AIS-equipped vessels are observed.
- **Coverage:** Global, multi-vessel-type (any AIS-equipped vessel).
- **Unit of measure:** Vessel-presence hours (one record per vessel, per hour).

## Typical Use Cases
- Maritime traffic pattern analysis.
- Fleet management and monitoring.
- Supply-chain visibility and port-congestion studies.
- Environmental and impact assessments (e.g., overlap with marine protected areas).

## Access Paths via 4Wings API
- **Visualization tiles:** Request PNG or MVT tiles for embedding in web maps.
- **Reports:** Export aggregated presence data in CSV, JSON, or TIFF format.
- **Analytics endpoints:** Query statistical summaries or cell-level interaction metrics.
- **Filtering:** Apply temporal, spatial, flag-state, vessel-type, and speed filters to tailor results.

Refer to the 4Wings API documentation for endpoint details, query parameters, and example requests:
- API docs: https://globalfishingwatch.org/our-apis/documentation
- Map visualization guide: https://globalfishingwatch.org/our-apis/documentation#map-visualization-4wings-api
- Postman collection: https://globalfishingwatch.org/our-apis/documentation#get-your-gfw-postman-collection-for-version-3

## Important Notes
- AIS vessel presence data provides density patterns and corridors, not full vessel tracks; for track-level insight use GFW's Map, Vessels API, or Events API.
- GFW's `gfwr` R package and Python API client will be updated to support the dataset soon.
- Feedback and support: https://global-fishing-watch.canny.io/ or email `support@globalfishingwatch.org`.

## Getting Started Checklist
1. Review the 4Wings API authentication model and obtain credentials.
2. Inspect the dataset metadata (`public-global-presence:latest`) to understand expected responses.
3. Prototype calls using the published Postman collection or your preferred HTTP client.
4. Combine the presence layer with contextual data (EEZ boundaries, MPAs, etc.) for richer analysis.
