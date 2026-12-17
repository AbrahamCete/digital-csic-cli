# digital-csic-cli

[digital-csic-cli](https://github.com/AbrahamCete/digital-csic-cli), de AbrahamCete (MIT):
consulta la producción científica abierta del CSIC en el repositorio institucional Digital.CSIC
(`digital.csic.es`) mediante sus protocolos XML públicos, con salida JSON por defecto y códigos de
salida estables. Incluye búsqueda OpenSearch Atom (`search`), ficha bibliográfica y derechos de
acceso OAI-PMH (`record`), envíos recientes por RSS 2.0 (`recent`), comunidades y colecciones de
institutos (`sets`), recolección acotada por página (`harvest`) y servidor MCP (`mcp`). Produce
binarios autónomos de Go (`CGO_ENABLED=0`) sin dependencias externas para Linux, macOS y Windows;
para uso local, consulta su README.

No requiere cuenta ni clave de API y no guarda sesiones, cookies ni ficheros locales. Solo realiza
peticiones HTTP `GET` de solo lectura: ninguna orden modifica datos ni instala servicios en segundo
plano, bloquea redirecciones entre distintos esquema, host o puerto, y nunca intenta sortear
CAPTCHAs ni protecciones anti-bot.

`digital-csic mcp` expone por stdio cinco herramientas de solo lectura (`readOnlyHint: true`,
`destructiveHint: false`, `idempotentHint: true`, `openWorldHint: true`): `csic_search`,
`csic_get_record`, `csic_recent`, `csic_list_sets` y `csic_harvest_records`. Un agente lo arranca
en local con `{"command": "digital-csic", "args": ["mcp"]}`.

## Límites y fuente de datos

- Tres protocolos XML públicos de Digital.CSIC (`https://digital.csic.es`, CSIC):
  - **OpenSearch Atom** (`/open-search/?query=...&start=...&rpp=...&format=atom`): Digital.CSIC usa
    índice 1-based (`start=0` equivale a `start=1`) y devuelve hasta `rpp - 1` registros; la CLI
    solicita `rpp = limit + 1` (tope 100), informa `requested_limit`, `requested_rpp` y `returned`,
    y solo emite `total_results` si viene en el XML.
  - **OAI-PMH 2.0** (`/dspace-oai/request`): soporta `GetRecord` (`oai_dc` y `datacite` por handle
    `10261/<id>`, URL o ID OAI), `ListSets` y `ListRecords`. Respeta `robots.txt` (`Crawl-delay: 3`
    y exclusión de `/discover` y `/dc/busqueda-avanzada/`) sin autopaginar en bucle; devuelve una
    sola página y `next_resumption_token` explícito. Nunca llama a `/rest` (403) ni `/server/api`.
  - **RSS 2.0 del sitio** (`/feed/rss_2.0/site`): últimos depósitos publicados en el repositorio.
- **Derechos y licencias**: preserva `dc:rights` / `rightsList` por registro, separa DOIs de
  financiadores (`10.13039/...`) del DOI principal y solo marca `open_access` cuando los derechos
  son explícitos. Los derechos de cada obra pertenecen a sus autores o licencias declaradas.
- **Seguridad y red**: respeta `HTTPS_PROXY`/`HTTP_PROXY` en tráfico real; `DIGITAL_CSIC_BASE_URL`
  se restringe a hosts loopback sin proxy y falla cerrado (código `2`) si queda vacío. Limita
  respuestas a 16 MiB, mapea `idDoesNotExist`/`noRecordsMatch` a código `3`, reintenta una vez en
  `503`/red con `Retry-After <= 5 s` y corta sin reintentar en `403`/`429`.

## Solapes

No se ha encontrado otro servidor MCP ni CLI mantenida de Digital.CSIC en `packages/` ni en `clis/`.

## Qué obliga a actualizarla

- Cambios en las rutas o esquemas XML de `/open-search/`, `/feed/rss_2.0/site` o
  `/dspace-oai/request` (`oai_dc` y `datacite`), o en la política de `robots.txt` de Digital.CSIC.
- Al revisar actualizaciones de `upstream/`, verificar que `internal/mcp/server.go` y
  `internal/csic/client.go` mantienen únicamente consultas `GET` de solo lectura y que `go.mod`
  sigue sin dependencias externas.
