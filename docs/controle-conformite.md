# Controle de conformite

## Infrastructure
- Ubuntu WSL2 : valide.
- Java 17, Scala 2.13.18, SBT 1.12.7 : valides.
- RustFS 1.0.7 : service operationnel.
- PostgreSQL 16.16 : connexion SQL validee.

## Exercice 1 - Collecte (19/12/2026)

- [x] Telechargement local dans data/raw.
- [x] Transfert du Parquet local vers RustFS.
- [x] Telechargement direct vers RustFS.
- [x] Verification des tailles et empreintes SHA-256.
- [x] Protection contre les ecrasements en execution sequentielle.
- [x] Six tests unitaires reussis.
- [x] Respect de l'arborescence Scala demandee.

### Resultats
- Janvier 2025 : 59158238 octets.
- Fevrier 2025 : 60343086 octets.
- Total RustFS : 119501324 octets.

Le bucket nyc-taxi contient le prefixe nyc_raw/.
Le fichier de fevrier est absent du dossier local data/raw,
confirmant le fonctionnement du transfert direct.
