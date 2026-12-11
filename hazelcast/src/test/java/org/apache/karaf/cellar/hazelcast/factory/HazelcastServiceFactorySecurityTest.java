/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.karaf.cellar.hazelcast.factory;

import com.hazelcast.config.Config;
import com.hazelcast.config.JavaSerializationFilterConfig;
import com.hazelcast.config.SSLConfig;
import com.hazelcast.config.XmlConfigBuilder;
import com.hazelcast.nio.SerializationClassNameFilter;
import java.util.Collections;

import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class HazelcastServiceFactorySecurityTest {

    private static final String SHIPPED_HAZELCAST_XML = "../assembly/src/main/resources/hazelcast.xml";

    @Test
    public void shippedDefaultGroupIsInsecure() {
        Config config = new Config();
        config.getGroupConfig().setName("cellar").setPassword("pass");
        Assert.assertTrue(HazelcastServiceFactory.hasInsecureDefaultGroup(config));
    }

    @Test
    public void customNameWithDefaultPasswordIsNotFlagged() {
        Config config = new Config();
        config.getGroupConfig().setName("my-cluster").setPassword("pass");
        Assert.assertFalse(HazelcastServiceFactory.hasInsecureDefaultGroup(config));
    }

    @Test
    public void defaultNameWithCustomPasswordIsNotFlagged() {
        Config config = new Config();
        config.getGroupConfig().setName("cellar").setPassword("s3cr3t");
        Assert.assertFalse(HazelcastServiceFactory.hasInsecureDefaultGroup(config));
    }

    @Test
    public void multicastEnabledIsInsecure() {
        Config config = new Config();
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(true);
        Assert.assertTrue(HazelcastServiceFactory.hasInsecureMulticastJoin(config));
    }

    @Test
    public void multicastDisabledIsNotFlagged() {
        Config config = new Config();
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        Assert.assertFalse(HazelcastServiceFactory.hasInsecureMulticastJoin(config));
    }

    @Test
    public void multicastEnabledIsFlaggedEvenWithEnterpriseOnlyTransportSettings() {
        // SSL/symmetric-encryption/socket-interceptor require Hazelcast Enterprise, they can't protect
        // a cluster running the Hazelcast OSS edition bundled with Cellar
        Config config = new Config();
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(true);
        config.getNetworkConfig().setSSLConfig(new SSLConfig().setEnabled(true));
        Assert.assertTrue(HazelcastServiceFactory.hasInsecureMulticastJoin(config));
    }

    @Test
    public void missingJavaSerializationFilterIsFlagged() {
        Assert.assertTrue(HazelcastServiceFactory.hasNoJavaSerializationFilter(new Config()));
    }

    @Test
    public void configuredJavaSerializationFilterIsNotFlagged() {
        Config config = new Config();
        config.getSerializationConfig().setJavaSerializationFilterConfig(new JavaSerializationFilterConfig());
        Assert.assertFalse(HazelcastServiceFactory.hasNoJavaSerializationFilter(config));
    }

    @Test
    public void nullConfigIsNeverFlagged() {
        Assert.assertFalse(HazelcastServiceFactory.hasInsecureDefaultGroup(null));
        Assert.assertFalse(HazelcastServiceFactory.hasInsecureMulticastJoin(null));
        Assert.assertFalse(HazelcastServiceFactory.hasNoJavaSerializationFilter(null));
    }

    @Test
    public void warnIfInsecureDefaultsNeverThrowsOnNullConfig() {
        HazelcastServiceFactory.warnIfInsecureDefaults(null);
    }

    @Test
    public void minimalXmlWithNoSslElementsDoesNotNpe() {
        // regression guard: src/test/resources/etc/hazelcast.xml has no <group>, <ssl>,
        // <symmetric-encryption>, <socket-interceptor> or <serialization> elements
        allowXxeProtectionFailures();
        Config config = new XmlConfigBuilder(getClass().getResourceAsStream("/etc/hazelcast.xml")).build();
        HazelcastServiceFactory.hasInsecureMulticastJoin(config);
        HazelcastServiceFactory.hasNoJavaSerializationFilter(config);
        HazelcastServiceFactory.warnIfInsecureDefaults(config);
    }

    @Test
    public void shippedAssemblyDefaultsAreSecure() throws Exception {
        // regression guard so the shipped assembly/src/main/resources/hazelcast.xml defaults
        // don't silently drift back to insecure values
        allowXxeProtectionFailures();
        Config config = new XmlConfigBuilder(SHIPPED_HAZELCAST_XML).build();
        Assert.assertFalse("multicast must be disabled by default",
                HazelcastServiceFactory.hasInsecureMulticastJoin(config));
        Assert.assertTrue("tcp-ip join must be enabled by default",
                config.getNetworkConfig().getJoin().getTcpIpConfig().isEnabled());
        Assert.assertEquals("tcp-ip join must only know the local host by default",
                Collections.singletonList("127.0.0.1"),
                config.getNetworkConfig().getJoin().getTcpIpConfig().getMembers());
        Assert.assertFalse("a Java deserialization filter must be configured by default",
                HazelcastServiceFactory.hasNoJavaSerializationFilter(config));
        Assert.assertFalse("the shipped configuration must not enable Hazelcast Enterprise only features",
                config.getNetworkConfig().getSSLConfig() != null && config.getNetworkConfig().getSSLConfig().isEnabled());
    }

    @Test
    public void shippedJavaSerializationFilterAllowsCellarAndJdkClasses() throws Exception {
        SerializationClassNameFilter filter = shippedJavaSerializationFilter();
        filter.filter("org.apache.karaf.cellar.bundle.ClusterBundleEvent");
        filter.filter("org.apache.karaf.cellar.core.Group");
        filter.filter("org.apache.karaf.cellar.hazelcast.HazelcastNode");
        // Karaf enums used by ClusterFeaturesEvent and ClusterRepositoryEvent
        filter.filter("org.apache.karaf.features.FeatureEvent$EventType");
        filter.filter("org.apache.karaf.features.RepositoryEvent$EventType");
        filter.filter("java.util.HashMap");
        filter.filter("java.lang.String");
        filter.filter("[Ljava.lang.String;");
        filter.filter("com.hazelcast.nio.Address");
    }

    @Test
    public void shippedJavaSerializationFilterRejectsOtherClasses() throws Exception {
        SerializationClassNameFilter filter = shippedJavaSerializationFilter();
        assertRejected(filter, "org.apache.commons.collections.functors.InvokerTransformer");
        assertRejected(filter, "org.apache.commons.collections4.functors.InvokerTransformer");
        assertRejected(filter, "com.sun.org.apache.xalan.internal.xsltc.trax.TemplatesImpl");
        assertRejected(filter, "org.codehaus.groovy.runtime.ConvertedClosure");
        assertRejected(filter, "org.apache.karaf.cellarx.Lookalike");
        assertRejected(filter, "org.apache.karaf.features.internal.service.FeaturesServiceImpl");
    }

    private static SerializationClassNameFilter shippedJavaSerializationFilter() throws Exception {
        allowXxeProtectionFailures();
        Config config = new XmlConfigBuilder(SHIPPED_HAZELCAST_XML).build();
        JavaSerializationFilterConfig filterConfig = config.getSerializationConfig().getJavaSerializationFilterConfig();
        Assert.assertNotNull(filterConfig);
        return new SerializationClassNameFilter(filterConfig);
    }

    private static void assertRejected(SerializationClassNameFilter filter, String className) {
        try {
            filter.filter(className);
            Assert.fail(className + " must be rejected by the shipped Java deserialization filter");
        } catch (SecurityException expected) {
            // expected
        }
    }

    // some JDKs ship a default TransformerFactory that doesn't support the XXE-protection
    // attributes Hazelcast's XmlConfigBuilder tries to set; same workaround as HazelcastServiceFactoryTest
    private static void allowXxeProtectionFailures() {
        System.setProperty("hazelcast.ignoreXxeProtectionFailures", "true");
        System.setProperty("javax.xml.transform.TransformerFactory", "com.sun.org.apache.xalan.internal.xsltc.trax.TransformerFactoryImpl");
    }

}
