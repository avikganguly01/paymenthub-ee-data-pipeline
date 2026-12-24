package org.mifos.ops.zeebe;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;

class NoCamelTest {

    @Test
    void nothingUsesCamel() {
        noClasses().should().dependOnClassesThat().resideInAPackage("org.apache.camel..")
                .check(new ClassFileImporter()
                        // a jar, such as core's, may hold classes of this package that use Camel
                        .withImportOption(new ImportOption.DoNotIncludeJars()).importPackages("org.mifos.ops"));
    }
}
