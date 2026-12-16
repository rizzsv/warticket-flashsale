-- Reverts 000006. The table is an audit log of reconciliation runs; dropping it loses only that history.

DROP TABLE IF EXISTS stock_discrepancies;
