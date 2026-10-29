{{ config(tags=['blue_green'], enabled=var('blue_green', false)) }}
{{ blue_green_diff('paysim_intermediate', 'int_paysim__dest_hourly_inflow') }}
