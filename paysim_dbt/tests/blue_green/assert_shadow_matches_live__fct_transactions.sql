{{ config(tags=['blue_green'], enabled=var('blue_green', false)) }}
{{ blue_green_diff('paysim_marts', 'fct_transactions') }}
