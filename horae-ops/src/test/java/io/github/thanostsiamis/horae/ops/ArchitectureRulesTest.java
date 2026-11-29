package io.github.thanostsiamis.horae.ops;

import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/** Enforces the layering rules documented in docs/architecture.md. */
@AnalyzeClasses(packages = "io.github.thanostsiamis.horae")
class ArchitectureRulesTest {

    @ArchTest
    static final ArchRule dashboardNeverTouchesStores = noClasses()
            .that().haveSimpleName("OpsDashboard")
            .should().dependOnClassesThat().haveSimpleNameEndingWith("Store")
            .as("OpsDashboard talks only to OpsService and read models, never to a store");

    @ArchTest
    static final ArchRule dashboardNeverUsesStorageSpi = noClasses()
            .that().haveSimpleName("OpsDashboard")
            .should().dependOnClassesThat().resideInAPackage("..api.spi..")
            .as("OpsDashboard must not reach around OpsService into the storage SPI");

    @ArchTest
    static final ArchRule storesNeverCallServices = noClasses()
            .that().haveSimpleNameEndingWith("Store")
            .should().dependOnClassesThat().haveSimpleName("DefaultHorae")
            .as("stores are adapters and must not call the scheduler facade");

    @ArchTest
    static final ArchRule apiNeverDependsOnInfrastructure = noClasses()
            .that().resideInAPackage("io.github.thanostsiamis.horae.api..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "io.github.thanostsiamis.horae.core..",
                    "io.github.thanostsiamis.horae.jdbc..",
                    "io.github.thanostsiamis.horae.ops..")
            .as("horae-api is a dependency-free vocabulary");
}
