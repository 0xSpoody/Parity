ALTER TABLE history_slice.minute_capture DROP CONSTRAINT minute_capture_check;
ALTER TABLE history_slice.minute_capture ADD CONSTRAINT minute_capture_month_window CHECK (
    last_date>=first_date AND last_date<(first_date+interval '1 month')::date
);
