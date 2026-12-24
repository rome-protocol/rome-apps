-- 0237_cpi_detail.down.sql
ALTER TABLE rome_via.cross_chain_correlations
    DROP COLUMN IF EXISTS cpi_detail;
