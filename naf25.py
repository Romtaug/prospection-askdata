# -*- coding: utf-8 -*-
"""
naf25.py - Passage automatique des codes NAF rev. 2 (62.01Z) a la NAF 2025 (62.10Y).

L'Insee remplace les codes les 5 et 6 janvier 2027. Avant cette date, l'API
recherche-entreprises REFUSE les nouveaux codes (erreur 400) ; apres, les anciens
ne trouvent plus rien. On ne peut donc pas melanger les deux listes : a chaque
collecte, choisir_codes() demande a l'API combien d'entreprises elle trouve avec
chaque liste et garde la bonne. config.yml reste ecrit en anciens codes.

Conversion : un nouveau code est retenu s'il recoit au moins PART_MIN d'un ancien
code de config.yml et si au moins PURETE_MIN de ses entreprises viennent de ces
anciens codes (sinon il ramenerait surtout des entreprises hors cible).
"""
import copy
import csv
import json
import os
import sys
import time

PART_MIN = 0.05
PURETE_MIN = 0.40
EXCLUS_MAX = 0.10      # part maximale venant de config.yml > exclure_liberaux
BASE_MIN = 0.50        # sous cette part de l'ancienne base, on n'ecrase rien

_ICI = os.path.dirname(os.path.abspath(__file__))
_DATA = None


def _data():
    global _DATA
    if _DATA is None:
        with open(os.path.join(_ICI, "naf2025.json"), encoding="utf-8") as f:
            _DATA = json.load(f)
    return _DATA


def libelle(code):
    """Libelle officiel d'un code NAF 2025 ('62.10Y' ou '6210Y'), '' si inconnu."""
    c = str(code or "").upper().replace(".", "")
    return _data()["libelles"].get(f"{c[:2]}.{c[2:]}", "")


def convertir(cfg):
    """{type: [nouveaux codes]} a partir des anciens codes de config.yml."""
    passages = _data()["passages"]
    total = {}
    for dest in passages.values():
        for new, n in dest.items():
            total[new] = total.get(new, 0) + n
    recus, retenus = {}, set()
    for typ, codes in (cfg.get("naf") or {}).items():
        for old in codes:
            dest = passages.get(old, {})
            tout = sum(dest.values())
            for new, n in dest.items():
                recus.setdefault(new, {})
                recus[new][typ] = recus[new].get(typ, 0) + n
                if n >= PART_MIN * tout:
                    retenus.add(new)
    exclus = cfg.get("exclure_liberaux") or []
    res = {typ: [] for typ in (cfg.get("naf") or {})}
    for new in sorted(retenus):
        if sum(recus[new].values()) < PURETE_MIN * total[new]:
            continue
        if sum(passages.get(o, {}).get(new, 0) for o in exclus) > EXCLUS_MAX * total[new]:
            continue
        res[max(recus[new], key=recus[new].get)].append(new)
    return res


def _compter(session, api, codes, entetes):
    """Nombre d'entreprises trouvees ; 0 si l'API refuse ces codes ; None si elle ne repond pas."""
    for essai in range(5):
        try:
            r = session.get(api, params={"activite_principale": ",".join(codes),
                                         "etat_administratif": "A", "per_page": 1},
                            headers=entetes, timeout=60)
            if r.status_code == 400 and "activite_principale" in r.text:
                return 0
            if r.status_code == 200:
                return int(r.json().get("total_results") or 0)
        except Exception as e:
            print(f"  ! test des codes NAF : {type(e).__name__}", file=sys.stderr)
        time.sleep(3 * (essai + 1))
    return None


def choisir_codes(cfg, session, api, user_agent):
    """Renvoie cfg avec la liste de codes que l'API comprend aujourd'hui. Arret si aucune."""
    entetes = {"User-Agent": user_agent}
    nouveaux = convertir(cfg)
    n_old = _compter(session, api, [c for v in cfg["naf"].values() for c in v], entetes)
    n_new = _compter(session, api, [c for v in nouveaux.values() for c in v], entetes)
    if n_old is None or n_new is None:
        sys.exit("API injoignable pendant le test des codes NAF : arret, la base n'est pas touchee.")
    if not n_old and not n_new:
        sys.exit("Ni les anciens ni les nouveaux codes NAF ne trouvent d'entreprise : arret, la base n'est pas touchee.")
    print(f"Codes NAF : {n_old} resultats en rev. 2, {n_new} en NAF 2025 -> "
          f"{'NAF 2025' if n_new > n_old else 'NAF rev. 2'}", file=sys.stderr)
    if n_new <= n_old:
        return cfg
    res = copy.deepcopy(cfg)
    res["naf"] = nouveaux
    return res


def proteger_base(rows, ancienne):
    """Arrete tout (code 1) si la collecte est anormalement petite face a la base en place."""
    if not os.path.exists(ancienne):
        return
    with open(ancienne, encoding="utf-8") as f:
        avant = sum(1 for r in csv.DictReader(f) if "sirene" in (r.get("source") or "sirene"))
    if len(rows) < BASE_MIN * avant:
        sys.exit(f"SECURITE : {len(rows)} entreprises collectees contre {avant} dans {ancienne}. "
                 "Arret, l'ancienne base est conservee.")
