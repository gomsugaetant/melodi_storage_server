# Melodi Storage Server

Serveur de stockage objet distribué compatible **S3** écrit en **Rust** (Axum / Tokio), inspiré de MinIO et conçu pour s’intégrer nativement avec **MELODI ERP** (via le module `melodi_storage_server`) ou toute application compatible AWS S3.

## Fonctionnalités principales

- **API S3 compatible** (Path-Style & Virtual-Host-Style) :
  - Gestion des buckets (`HEAD`, `PUT`, `DELETE`, `ListBuckets`)
  - Gestion des objets (`PUT`, `GET`, `HEAD`, `DELETE`, `CopyObject`)
  - Streaming & téléchargement partiel HTTP **`Range` (`206 Partial Content`)**
  - **Upload Multipart** (`InitiateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`)
  - Exploration hiérarchique **`ListObjectsV2`** (`prefix`, `delimiter`, `continuation-token`)
  - Métadonnées personnalisées (`x-amz-meta-*`, dont la visibilité `public`/`private`)
- **Sécurité & Authentification** :
  - Signature **AWS Signature V4** (`Authorization` header + URLs pré-signées `X-Amz-Signature` / `UNSIGNED-PAYLOAD`)
  - Gestion **IAM** (utilisateurs, clés d’accès, politiques)
  - Console d’administration Web intégrée (port `9001`, authentification JWT)
- **Architecture distribuée & Cluster** :
  - Plan de contrôle central (`melodi_storage_server`) + agents de stockage (`melodi_agent`)
  - Sharding, réplication asynchrone entre buckets, quotas et mises à jour OTA signées (Ed25519)

## Architecture du projet

```text
melodi_storage_server/
├── Cargo.toml
├── melodi.example.toml      # Modèle de configuration
├── src/
│   ├── main.rs              # Binaire principal (Control Plane + API S3 + Console)
│   ├── lib.rs
│   ├── config.rs            # Configuration TOML / ENV (MELODI_*) / CLI
│   ├── error.rs             # Erreurs S3 & HTTP
│   ├── s3/                  # Endpoints S3, Multipart, ListObjectsV2
│   ├── auth/                # AWS SigV4 & Presigned URLs
│   ├── iam/                 # Utilisateurs, clés d'accès & politiques
│   ├── storage/             # Moteur de stockage local / objets
│   ├── cluster/             # Sharding, réplication, quotas, OTA
│   ├── agent/               # Logique agent de stockage
│   ├── console/             # Console d'administration Web (:9001)
│   └── bin/
│       └── melodi_agent.rs  # Binaire agent de stockage distribué
└── tests/
    ├── sigv4_tests.rs
    ├── iam_tests.rs
    ├── s3_integration_tests.rs
    └── cluster_tests.rs
```

## Démarrage rapide

### Prérequis
- Rust (édition 2024, `cargo`)

### Configuration
Copiez le fichier d’exemple et adaptez les paramètres si besoin :

```bash
cp melodi.example.toml melodi.toml
```

Les variables d’environnement `MELODI_*` surchargent `melodi.toml`, et les flags CLI surchargent les deux.

### Lancer le serveur

```bash
cargo run --bin melodi_storage_server
```

Par défaut :
- **API S3** : `http://0.0.0.0:9000`
- **Console Admin** : `http://0.0.0.0:9001`
- **Identifiants root par défaut** : `melodiadmin` / `melodiadmin` (à changer en production)

### Lancer un agent de stockage

```bash
cargo run --bin melodi_agent
```

### Lancer les tests

```bash
cargo test
```

## Intégration avec MELODI ERP

1. Activez le module **`melodi_storage_server`** dans **MELODI ERP → Gestion → Modules**.
2. Configurez l’endpoint (`http://127.0.0.1:9000`), le bucket et les clés d’accès dans **Paramètres → Stockage & Fichiers → Melodi Storage Server → Configurer** (`/admin/melodi_storage_server`).
3. Testez la connexion puis activez le fournisseur et définissez-le par défaut si souhaité.

## Branches Git

- `main` : branche principale stable (releases)
- `develop` : branche d’intégration / développement courant
