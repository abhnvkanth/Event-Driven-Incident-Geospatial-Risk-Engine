package com.example.incidents;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedAlertRepository extends JpaRepository<ProcessedAlert, String> {}