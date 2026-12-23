package org.mifos.ops.zeebe;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

class NoCamelTest {

    @Test
    void nothingUsesCamel() {
        noClasses().should().dependOnClassesThat().resideInAPackage("org.apache.camel..")
                .check(new ClassFileImporter().importPackages("org.mifos.ops"));
    }
}
