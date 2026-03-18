"""
Central configuration loader.

Reads .env and parses Connect.md, import.md, select.md at runtime to produce
typed config objects used by both the local deployment tooling and the notebooks.
"""
import os
import re
import logging
from dataclasses import dataclass, field
from pathlib import Path
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).parent.parent


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class SiteConfig:
    site_id: str
    name: str
    status: str  # 'Online' | 'Maintenance'

    @property
    def is_active(self) -> bool:
        return self.status.lower() == "online"


@dataclass
class SFCCConfig:
    client_id: str
    client_secret: str
    token_url: str
    scope: str
    shortcode: str
    org_id: str
    sites: list = field(default_factory=list)  # list[SiteConfig]

    @property
    def api_base_url(self) -> str:
        return (
            f"https://{self.shortcode}.api.commercecloud.salesforce.com"
            f"/checkout/orders/v1/organizations/{self.org_id}/orders"
        )

    @property
    def active_sites(self) -> list:
        return [s for s in self.sites if s.is_active]


@dataclass
class DatabricksConfig:
    host: str
    token: str
    workspace_path: str = (
        "/Workspace/Users/emil.karlsson@husqvarnagroup.com"
        "/salesmanagement/salesforce"
    )
    catalog: str = "marketing_insight_prod"
    schema: str = "salesmanagement"
    bronze_table: str = "b2c_bronze_orders"
    state_table: str = "b2c_sfcc_ingestion_state"
    secret_scope: str = "sfcc-b2c"

    @property
    def api_base(self) -> str:
        host = self.host.rstrip("/")
        return host if host.startswith("https://") else f"https://{host}"

    @property
    def full_bronze_table(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.bronze_table}"

    @property
    def full_state_table(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.state_table}"


# ---------------------------------------------------------------------------
# .md parsers
# ---------------------------------------------------------------------------

def _parse_select_md(path: Path) -> list:
    """
    Parse select.md to extract site list.

    Expected line format (from file):
        Husqvarna UK  husqvarna_uk   Online
    """
    sites = []
    if not path.exists():
        logger.warning("select.md not found at %s", path)
        return sites

    content = path.read_text()
    pattern = re.compile(
        r"Husqvarna\s+(\w+)\s+(husqvarna_\w+)\s+(Online|Maintenance)",
        re.IGNORECASE,
    )
    for match in pattern.finditer(content):
        name_suffix, site_id, status = match.groups()
        sites.append(
            SiteConfig(
                site_id=site_id,
                name=f"Husqvarna {name_suffix.title()}",
                status=status.capitalize(),
            )
        )

    logger.info("Parsed %d sites from select.md (%d active)", len(sites), sum(1 for s in sites if s.is_active))
    return sites


def _parse_connect_md(path: Path) -> dict:
    """
    Extract auth details from Connect.md.
    Falls back to known defaults when patterns are not found.
    """
    defaults = {
        "token_url": "https://account.demandware.com/dwsso/oauth2/access_token",
        "scope": "SALESFORCE_COMMERCE_API:bgbl_prd sfcc.orders.rw",
    }
    if not path.exists():
        logger.warning("Connect.md not found — using defaults for token_url/scope")
        return defaults

    content = path.read_text()
    result = dict(defaults)

    token_match = re.search(r'TOKEN_URL\s*=\s*["\']?([^\s"\']+)', content)
    if token_match:
        result["token_url"] = token_match.group(1)

    # scope can appear as a string value in a dict literal
    scope_match = re.search(r'"scope"\s*:\s*"([^"]+)"', content)
    if scope_match:
        result["scope"] = scope_match.group(1)

    return result


def _parse_import_md(path: Path) -> dict:
    """
    Extract API endpoint details from import.md (shortcode, org_id).
    """
    defaults = {
        "shortcode": "",
        "org_id": "",
    }
    if not path.exists():
        logger.warning("import.md not found — using defaults for shortcode/org_id")
        return defaults

    content = path.read_text()
    result = dict(defaults)

    shortcode_match = re.search(r'shortcode\s*=\s*["\']([^"\']+)', content)
    if shortcode_match:
        result["shortcode"] = shortcode_match.group(1)

    org_match = re.search(r'org_id\s*=\s*["\']([^"\']+)', content)
    if org_match:
        result["org_id"] = org_match.group(1)

    return result


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def load_config():
    """
    Load SFCCConfig + DatabricksConfig from .env and .md context files.

    Returns:
        (SFCCConfig, DatabricksConfig)
    """
    load_dotenv(PROJECT_ROOT / ".env")

    connect_info = _parse_connect_md(PROJECT_ROOT / "Connect.md")
    import_info = _parse_import_md(PROJECT_ROOT / "import.md")
    sites = _parse_select_md(PROJECT_ROOT / "select.md")

    sfcc = SFCCConfig(
        client_id=os.environ["SFCC_CLIENT_ID"],
        client_secret=os.environ["SFCC_CLIENT_SECRET"],
        token_url=connect_info["token_url"],
        scope=connect_info["scope"],
        shortcode=import_info["shortcode"],
        org_id=import_info["org_id"],
        sites=sites,
    )

    db = DatabricksConfig(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_TOKEN"],
    )

    logger.info(
        "Config loaded: %d SFCC sites (%d active), Databricks host=%s",
        len(sfcc.sites),
        len(sfcc.active_sites),
        db.host,
    )
    return sfcc, db
