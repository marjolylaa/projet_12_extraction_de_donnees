# Modèle Conceptuel de Données (MCD) — Analyse Multimodale (Texte + Image)

Ce document formalise la représentation **métier** des données issues du pipeline d'extraction et de transformation, en vue de leur exploitation dans un cas d'usage d'intelligence artificielle (classification de désinformation multimodale, NLP et Vision par ordinateur).

---

## 1. Diagramme Conceptuel (Mermaid — MCD)

```mermaid
erDiagram
    SOURCE_MEDIA ||--o{ PUBLICATION : "publie"
    CATEGORIE_LABEL ||--o{ PUBLICATION : "qualifie"
    PUBLICATION ||--o{ MEDIA_IMAGE : "illustre_par"
    EXECUTION_TRANSFORMATION ||--o{ PUBLICATION : "produit_et_audite"

    SOURCE_MEDIA {
        identifiant nom_source "Nom canonique de la source"
        categorie type_source "Flux RSS/HTML ou API REST JSON ou Dataset TSV"
        texte domaine_source "Domaine editorial normalise"
    }

    CATEGORIE_LABEL {
        identifiant label_normalise "desinformation ou fiable ou verifie_factcheck ou non_labellise"
        texte label_brut "Etiquette d origine dont sous-classe 6-way Fakeddit"
        texte niveau_fiabilite "Fiabilite editoriale ou supervision"
    }

    PUBLICATION {
        identifiant id_publication "Identifiant unique deterministe"
        empreinte empreinte_contenu "SHA-256 du couple texte et image"
        uri url_article "Lien canonique HTTPS"
        texte titre "Titre nettoye NFC"
        texte contenu "Corps textuel nettoye NFC"
        texte texte_complet "Concatenation titre et contenu pour NLP"
        code_langue langue "Code ISO 639-1 normalise"
        entier nb_mots_titre "Volume lexical du titre"
        entier nb_mots_texte "Volume lexical du contenu"
        entier longueur_texte "Nombre de caracteres total"
        horodatage date_publication "Date de publication UTC"
        entier annee_publication "Annee extraite"
        entier mois_publication "Mois extrait 1 a 12"
        empreinte auteur_hash "Auteur pseudonymise SHA-256 RGPD"
        booleen association_texte_image_valide "Coherence couple multimodal"
        categorie statut_modalite "multimodal_complet ou texte_seul ou image_seule ou incomplet"
    }

    MEDIA_IMAGE {
        uri image_url "URL HTTPS publique de l image"
        categorie image_format "Format bitmap valide jpeg png webp gif"
        booleen image_accessible "Accessibilite HTTP 200 verifiee"
        chemin image_locale "Chemin local optionnel si telechargee"
    }

    EXECUTION_TRANSFORMATION {
        identifiant schema_version "Version du contrat de transformation"
        empreinte reproducibility_hash "SHA-256 de l ensemble transforme"
        horodatage date_extraction "Horodatage de collecte UTC"
        entier total_transformes "Volume exporte"
        decimal taux_association_multimodale "Part des couples texte-image valides"
    }
```

### Cardinalités et règles d'intégrité métier
1. **Unicité & déduplication** : chaque `PUBLICATION` est identifiée de manière unique et déterministe par `(id_publication, empreinte_contenu)`. Deux exécutions sur les mêmes données brutes produisent exactement le même jeu de sortie et le même `reproducibility_hash`.
2. **Relation `SOURCE_MEDIA` → `PUBLICATION` (`1..N`)** : une source éditoriale ou un dataset (ex. Les Décodeurs, AFP Factuel, NewsData.io, Fakeddit) produit zéro à plusieurs publications ; chaque publication provient d'une unique source.
3. **Relation `PUBLICATION` → `MEDIA_IMAGE` (`0..N`)** : une publication peut être illustrée par 0, 1 ou plusieurs images. Seules les images HTTPS publiques, accessibles (`HTTP 200`) et de format bitmap autorisé (`jpeg`, `png`, `webp`, `gif` — `svg` exclu par sécurité) sont retenues comme valides.
4. **Contrôle d'association texte-image** : une publication est qualifiée `multimodal_complet` (`association_texte_image_valide = Vrai`) **uniquement si** son texte atteint le seuil lexical minimal (`min_text_words`, par défaut `>= 3`) **et** qu'au moins une `MEDIA_IMAGE` associée est valide.
5. **Confidentialité (RGPD)** : aucune identité d'auteur ou adresse e-mail n'est conservée en clair ; l'attribut `auteur_hash` stocke un condensat SHA-256 salé.

---

## 2. Flux logique du pipeline de transformation

```mermaid
flowchart LR
    A["Donnees brutes (JSON / CSV)"] --> B["1. Lecture securisee (validation format)"]
    B --> C["2. Traitement modulaire"]
    C --> C1["nettoie_texte() : NFC + retrait HTML/URLs"]
    C --> C2["normalise_date() & normalise_langue()"]
    C --> C3["mappe_label() : taxonomie IA"]
    C --> C4["valide_image() & verifie_association_texte_image()"]
    C1 & C2 & C3 & C4 --> D["Deduplication + Tri deterministe + Journalisation"]
    D --> E["3. Export reproductible (JSON audit + CSV securise)"]
```

---

## 3. Dictionnaire métier des champs et rôle IA

| Champ | Entité conceptuelle | Type conceptuel | Contrainte | Rôle dans le cas d'usage IA (NLP / Vision / Classification) |
| :--- | :--- | :--- | :--- | :--- |
| `id_publication` | `PUBLICATION` | Identifiant (16 car. hex) | Obligatoire, unique | Clé de jointure texte↔image et split train/val/test sans fuite de données |
| `empreinte_contenu` | `PUBLICATION` | Empreinte SHA-256 | Obligatoire, unique | Détection de doublons exacts de contenu entre sources différentes |
| `source` | `SOURCE_MEDIA` | Catégorie | Obligatoire | Stratification et analyse de biais par éditeur / plateforme |
| `type_source` | `SOURCE_MEDIA` | Catégorie | Obligatoire | Distinction origine (`rss_html`, `api_json`, `dataset_tsv`) pour audit qualité |
| `domaine_source` | `SOURCE_MEDIA` | Texte normalisé | Dérivé de l'URL | Feature méta-contextuelle / contrôle de diversité des domaines |
| `url_article` | `PUBLICATION` | URI HTTPS | Obligatoire | Traçabilité et vérification humaine (fact-checking / explicabilité) |
| `auteur_hash` | `PUBLICATION` | Empreinte SHA-256 | Optionnel (RGPD) | Regroupement par auteur sans exposer de donnée personnelle (PII) |
| `date_extraction` | `EXECUTION_TRANSFORMATION` | Horodatage UTC | Optionnel | Audit et fraîcheur du dataset |
| `titre` | `PUBLICATION` | Texte nettoyé (NFC) | Obligatoire | Entrée **NLP** (encodage titre / détection de titres sensationnalistes) |
| `contenu` | `PUBLICATION` | Texte nettoyé (NFC) | Optionnel | Entrée **NLP** (corps de l'article / contexte sémantique) |
| `texte_complet` | `PUBLICATION` | Texte nettoyé (NFC) | Généré | Entrée **NLP** principale pour tokeniseur / Transformer (CamemBERT, XLM-R…) |
| `langue` | `PUBLICATION` | Code ISO 639-1 | Obligatoire (`fr`, `en`, `inconnu`) | Routage vers le bon modèle NLP (monolingue FR vs multilingue) |
| `nb_mots_titre` | `PUBLICATION` | Entier >= 0 | Généré | Feature tabulaire / filtrage qualité des titres trop courts |
| `nb_mots_texte` | `PUBLICATION` | Entier >= 0 | Généré | Feature tabulaire / critère d'exploitabilité NLP |
| `longueur_texte` | `PUBLICATION` | Entier >= 0 | Généré | Dimensionnement des fenêtres de contexte (`max_length` tokeniseur) |
| `date_publication` | `PUBLICATION` | Horodatage UTC | Optionnel | Split temporel (éviter la fuite du futur) et suivi de dérive (*concept drift*) |
| `annee_publication` | `PUBLICATION` | Entier (AAAA) | Généré | Agrégation et équilibrage temporel du jeu de données |
| `mois_publication` | `PUBLICATION` | Entier (1–12) | Généré | Analyse de saisonnalité des événements d'actualité |
| `image_url` | `MEDIA_IMAGE` | URI HTTPS | Optionnel | Référence distante de l'image principale associée au texte |
| `image_format` | `MEDIA_IMAGE` | Catégorie (`jpeg`, `png`, `webp`, `gif`) | Optionnel | Compatibilité du décodeur **Vision** (Pillow / torchvision) |
| `image_accessible` | `MEDIA_IMAGE` | Booléen | Obligatoire | Filtre qualité garantissant que le lien d'image est exploitable |
| `image_locale` | `MEDIA_IMAGE` | Chemin fichier | Optionnel | Chargement hors-ligne rapide par le `DataLoader` **Vision** (CLIP, ResNet, ViT) |
| `nb_images_total` | `PUBLICATION` | Entier >= 0 | Généré | Indicateur de richesse visuelle brute de la publication |
| `nb_images_valides` | `PUBLICATION` | Entier >= 0 | Généré | Nombre d'images réellement exploitables après validation |
| `association_texte_image_valide` | `PUBLICATION` | Booléen | Généré | Filtre d'intégrité pour l'entraînement de modèles **multimodaux** (texte + image) |
| `statut_modalite` | `PUBLICATION` | Catégorie fermée | Généré | Routage fin : `multimodal_complet`, `texte_seul`, `image_seule`, `incomplet` |
| `label_brut` | `CATEGORIE_LABEL` | Texte | Optionnel | Conservation fidèle de la supervision d'origine (inclut la sous-classe 6-way Fakeddit, ex. `fakeddit_fake:manipulated_content`) |
| `label_normalise` | `CATEGORIE_LABEL` | Catégorie cible | Obligatoire | **Variable cible (y)** harmonisée (`desinformation`, `fiable`, `verifie_factcheck`, `non_labellise`) pour la classification supervisée / semi-supervisée |
