/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package org.apache.karaf.cellar.hazelcast.factory;

import java.util.LinkedList;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import com.hazelcast.config.Config;
import com.hazelcast.config.GroupConfig;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import org.apache.karaf.cellar.core.utils.CombinedClassLoader;
import org.osgi.framework.BundleContext;

/**
 * Factory for Hazelcast instance, including integration with OSGi ServiceRegistry and ConfigAdmin.
 */
public class HazelcastServiceFactory {

    static final String INSECURE_DEFAULT_GROUP_NAME = "cellar";
    static final String INSECURE_DEFAULT_GROUP_PASSWORD = "pass";

    private BundleContext bundleContext;
    private CombinedClassLoader combinedClassLoader;
    private HazelcastConfigurationManager configurationManager;

    private CountDownLatch initializationLatch = new CountDownLatch(1);
    private CountDownLatch instanceLatch = new CountDownLatch(1);
    private HazelcastInstance instance;

    public void init() {
        if (combinedClassLoader != null) {
            combinedClassLoader.addBundle(bundleContext.getBundle());
        }
        initializationLatch.countDown();
    }

    public void destroy() {
        if (instance != null) {
            instance.getLifecycleService().shutdown();
        }
    }

    public void update(Map properties) throws InterruptedException {
        if (configurationManager.isUpdated(properties) && instance != null) {
            // updating the member list
            HazelcastConfigurationManager.LOGGER.info("Updating the member list to: {}", configurationManager.getDiscoveredMemberSet());
            instance.getConfig().getNetworkConfig().getJoin().getTcpIpConfig()
                    .setMembers(new LinkedList<String>(configurationManager.getDiscoveredMemberSet()));
        }
    }

    /**
     * Return the local Hazelcast instance.
     *
     * @return the Hazelcast instance.
     */
    public HazelcastInstance getInstance() throws InterruptedException {
        if (instance == null) {
            initializationLatch.await();
            this.instance = buildInstance();
            instanceLatch.countDown();
        }
        return instance;
    }

    /**
     * Build a {@link HazelcastInstance}.
     *
     * @return the Hazelcast instance.
     */
    private HazelcastInstance buildInstance() {
        if (combinedClassLoader != null) {
            Thread.currentThread().setContextClassLoader(combinedClassLoader);
        }
        Config config = configurationManager.getHazelcastConfig();
        warnIfInsecureDefaults(config);
        return Hazelcast.newHazelcastInstance(config);
    }

    /**
     * Checks whether the given Hazelcast configuration still uses the group name/password shipped
     * as Cellar defaults ("cellar"/"pass"). Both must match (not either alone), so an operator who
     * deliberately reused just the name (or just the password) isn't flagged.
     *
     * @param config the Hazelcast configuration.
     * @return true if the group name and password are both still the shipped defaults.
     */
    static boolean hasInsecureDefaultGroup(Config config) {
        if (config == null || config.getGroupConfig() == null) {
            return false;
        }
        GroupConfig groupConfig = config.getGroupConfig();
        return INSECURE_DEFAULT_GROUP_NAME.equals(groupConfig.getName())
                && INSECURE_DEFAULT_GROUP_PASSWORD.equals(groupConfig.getPassword());
    }

    /**
     * Checks whether multicast auto-join is enabled. Hazelcast OSS doesn't authenticate members, and
     * the transport protections (SSL, symmetric-encryption, socket-interceptor) are Hazelcast
     * Enterprise features that can't be enabled with the Hazelcast edition bundled with Cellar, so
     * multicast always lets any host on the segment discover and join the cluster.
     *
     * @param config the Hazelcast configuration.
     * @return true if multicast join is enabled.
     */
    static boolean hasInsecureMulticastJoin(Config config) {
        if (config == null) {
            return false;
        }
        NetworkConfig networkConfig = config.getNetworkConfig();
        return networkConfig != null && networkConfig.getJoin() != null
                && networkConfig.getJoin().getMulticastConfig() != null
                && networkConfig.getJoin().getMulticastConfig().isEnabled();
    }

    /**
     * Checks whether no Java deserialization filter is configured, meaning any serializable class
     * available to Hazelcast can be deserialized from cluster messages.
     *
     * @param config the Hazelcast configuration.
     * @return true if no Java deserialization filter is configured.
     */
    static boolean hasNoJavaSerializationFilter(Config config) {
        if (config == null || config.getSerializationConfig() == null) {
            return false;
        }
        return config.getSerializationConfig().getJavaSerializationFilterConfig() == null;
    }

    /**
     * Logs a prominent, non-blocking warning if the given Hazelcast configuration matches known
     * insecure shipped defaults. Never throws: a failure here must never prevent Hazelcast/Cellar
     * from starting.
     *
     * @param config the Hazelcast configuration.
     */
    static void warnIfInsecureDefaults(Config config) {
        try {
            if (hasInsecureDefaultGroup(config)) {
                HazelcastConfigurationManager.LOGGER.warn(
                        "CELLAR HAZELCAST SECURITY WARNING: the Hazelcast group name and password are still set to " +
                        "the well-known Cellar defaults (\"cellar\"/\"pass\"). Hazelcast OSS does NOT authenticate " +
                        "cluster members: the group password is ignored, and any host that can reach the Hazelcast " +
                        "ports can join this cluster and push cluster events (including bundle installs) to every " +
                        "node. Make sure only trusted cluster nodes can reach the Hazelcast ports, and change the " +
                        "group name to avoid accidentally joining other Cellar clusters. See the 'Security " +
                        "considerations' section of the Cellar Hazelcast documentation.");
            }
            if (hasInsecureMulticastJoin(config)) {
                HazelcastConfigurationManager.LOGGER.warn(
                        "CELLAR HAZELCAST SECURITY WARNING: multicast discovery is enabled. Any host on the same " +
                        "network segment can discover and join this Cellar cluster and push cluster events " +
                        "(including bundle installs) to every node. Unless this network contains trusted hosts " +
                        "only, disable multicast in etc/hazelcast.xml, use tcp-ip discovery, and make sure only " +
                        "trusted cluster nodes can reach the Hazelcast ports. See the 'Security considerations' " +
                        "section of the Cellar Hazelcast documentation.");
            }
            if (hasNoJavaSerializationFilter(config)) {
                HazelcastConfigurationManager.LOGGER.warn(
                        "CELLAR HAZELCAST SECURITY WARNING: no Java deserialization filter is configured. Any " +
                        "serializable class can be deserialized from cluster messages. Add a " +
                        "<java-serialization-filter> to the <serialization> element of etc/hazelcast.xml (see the " +
                        "hazelcast.xml shipped with Cellar). See the 'Security considerations' section of the " +
                        "Cellar Hazelcast documentation.");
            }
        } catch (Exception e) {
            HazelcastConfigurationManager.LOGGER.debug("Error while checking Hazelcast configuration for insecure defaults", e);
        }
    }

    public BundleContext getBundleContext() {
        return bundleContext;
    }

    public void setBundleContext(BundleContext bundleContext) {
        this.bundleContext = bundleContext;
    }

    public CombinedClassLoader getCombinedClassLoader() {
        return combinedClassLoader;
    }

    public void setCombinedClassLoader(CombinedClassLoader combinedClassLoader) {
        this.combinedClassLoader = combinedClassLoader;
    }
    
    public void setConfigurationManager(HazelcastConfigurationManager configurationManager) {
        this.configurationManager = configurationManager;
    }

}
