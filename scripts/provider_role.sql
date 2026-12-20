-- Run once as database owner via psql outside the application.
-- Leave LOGIN disabled until the separate password has been set.
BEGIN;
CREATE ROLE ft_provider NOLOGIN NOINHERIT CONNECTION LIMIT 6;
ALTER ROLE ft_provider SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE :"DBNAME" TO ft_provider;
GRANT USAGE ON SCHEMA public TO ft_provider;

GRANT SELECT (account_id, id, snapshot_date, snapshot_at, currency, total_value,
              total_shares, total_bonds, total_etf, total_currencies, total_futures, expected_yield)
    ON public.portfolio_snapshots TO ft_provider;
GRANT SELECT (account_id, id, snapshot_date, snapshot_at, currency, total_value)
    ON public.intraday_portfolio_snapshots TO ft_provider;
GRANT SELECT (id, snapshot_id, figi, instrument_uid, asset_uid, ticker, name, instrument_type,
              quantity, currency, current_price, current_nkd, position_value, weight_pct,
              expected_yield, expected_yield_pct)
    ON public.portfolio_positions TO ft_provider;
GRANT SELECT (id, snapshot_id, figi, instrument_uid, asset_uid, ticker, name, instrument_type,
              quantity, currency, current_price, position_value, weight_pct)
    ON public.intraday_portfolio_positions TO ft_provider;
GRANT SELECT (account_id, operation_id, parent_operation_id, operation_type, cashflow_category, state,
              date, amount, currency, instrument_type, figi, instrument_uid, asset_uid,
              price, commission, yield, accrued_int, quantity, quantity_done)
    ON public.operations TO ft_provider;
GRANT SELECT (account_id, synced_through) ON public.operation_sync TO ft_provider;
GRANT SELECT (account_id, id, figi, instrument_uid, ticker, name, instrument_type, event_type,
              payment_date, quantity, amount_per_unit, expected_amount, currency, fetched_at, source_event_type)
    ON public.payout_calendar_events TO ft_provider;
GRANT SELECT (id, last_seen_at, asset_uid, instrument_uid, figi, ticker, name)
    ON public.asset_aliases TO ft_provider;
GRANT SELECT (figi, ticker, name) ON public.instruments TO ft_provider;

DO $$
BEGIN
    IF has_schema_privilege('ft_provider', 'public', 'CREATE')
       OR has_database_privilege('ft_provider', current_database(), 'CREATE')
       OR EXISTS (
           SELECT FROM pg_class WHERE relnamespace='public'::regnamespace AND relkind IN ('r','p','v') AND (
               has_any_column_privilege('ft_provider', oid, 'INSERT,UPDATE')
               OR has_table_privilege('ft_provider', oid, 'DELETE,TRUNCATE')
           )
       )
       OR has_column_privilege('ft_provider','public.portfolio_positions','raw_payload_json','SELECT')
       OR has_column_privilege('ft_provider','public.operations','description','SELECT')
    THEN
        RAISE EXCEPTION 'Unexpected inherited privileges';
    END IF;
END $$;
COMMIT;
