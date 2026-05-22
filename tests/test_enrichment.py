"""Tests for DataEnricher."""
import pytest
from src.utils.data_enrichment import DataEnricher


class TestDataEnricher:
    def test_init(self):
        enricher = DataEnricher()
        assert enricher.enrichments_applied == 0

    def test_enrich_hash(self):
        enricher = DataEnricher()
        record = {"name": "test", "email": "test@example.com"}
        result = enricher.enrich_hash(record, ["name", "email"])
        assert "record_hash" in result
        assert len(result["record_hash"]) == 16

    def test_enrich_derived(self):
        enricher = DataEnricher()
        record = {"first": "John", "last": "Doe"}
        result = enricher.enrich_derived_field(record, "full_name", "{first} {last}")
        assert result["full_name"] == "John Doe"

    def test_enrich_timestamp_unix(self):
        enricher = DataEnricher()
        record = {"created_at": 1700000000}
        result = enricher.enrich_timestamp(record, "created_at")
        assert "created_at_parsed" in result
        assert result["created_at_parsed"]["year"] == 2023

    def test_enrich_timestamp_iso(self):
        enricher = DataEnricher()
        record = {"created_at": "2024-01-15T10:30:00Z"}
        result = enricher.enrich_timestamp(record, "created_at")
        assert "created_at_parsed" in result

    def test_enrich_lookup(self):
        enricher = DataEnricher()
        enricher.load_reference_data("countries", {"US": {"name": "United States", "code": "US"}})
        record = {"country_code": "US"}
        result = enricher.enrich_lookup(record, "country_code", "countries")
        assert "ref_name" in result
        assert result["ref_name"] == "United States"

    def test_enrich_batch(self):
        enricher = DataEnricher()
        records = [{"name": "a"}, {"name": "b"}]
        enrichments = [{"type": "hash", "fields": ["name"]}]
        result = enricher.enrich_batch(records, enrichments)
        assert len(result) == 2
        assert all("record_hash" in r for r in result)

    def test_geo_ip(self):
        enricher = DataEnricher()
        result = enricher.enrich_geo_ip("8.8.8.8")
        assert "country" in result

    def test_stats(self):
        enricher = DataEnricher()
        assert "enrichments_applied" in enricher.get_stats()
        assert "reference_keys" in enricher.get_stats()
