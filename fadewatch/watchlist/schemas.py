from collections import Counter
from datetime import date
from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .constants import COUNTRY_PATTERN


class NetworkType(StrEnum):
    """What a network mainly does, which shapes how an outage looks."""

    # Services people use directly: social media, search, video.
    CONTENT = "content"
    # Rented computing and storage.
    CLOUD = "cloud"
    # Content delivery networks: copies of other sites, close to users.
    CDN = "cdn"
    # Servers and virtual machines for rent.
    HOSTING = "hosting"
    # Carriers that sell connectivity to other networks.
    TRANSIT = "transit"
    # Providers that connect homes and businesses.
    ACCESS = "access"
    # Mobile operators.
    MOBILE = "mobile"
    # Universities, research centres and school networks.
    RESEARCH_EDUCATION = "research_education"
    # Government and public bodies.
    PUBLIC_SECTOR = "public_sector"
    # Data centres that host other companies' equipment.
    DATA_CENTRE = "data_centre"


class WatchedNetwork(BaseModel):
    """One autonomous system: a network with its own routing policy,
    identified by its AS number (ASN)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    asn: int = Field(ge=1)
    name: str = Field(min_length=1)
    # The company or body behind it; several ASNs can share one.
    organisation: str = Field(min_length=1)
    # Where the organisation is based.
    country: str = Field(pattern=COUNTRY_PATTERN)
    type: NetworkType
    reason: str = Field(min_length=1)


class WatchlistChange(BaseModel):
    """A change made after the watchlist was frozen, and why."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    date: date
    reason: str = Field(min_length=1)


class Watchlist(BaseModel):
    """evaluation/watchlist.yaml."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    frozen_on: date
    networks: list[WatchedNetwork] = Field(min_length=1)
    changes: list[WatchlistChange] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_unique(self) -> Self:
        counts = Counter(network.asn for network in self.networks)
        repeated = sorted(asn for asn, count in counts.items() if count > 1)
        if repeated:
            raise ValueError(f"networks listed more than once: {repeated}")
        return self

    @property
    def names(self) -> dict[int, str]:
        """ASN -> name, the form an incident's watched_networks takes."""
        return {network.asn: network.name for network in self.networks}
