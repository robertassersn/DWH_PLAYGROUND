FROM apache/airflow:3.4.0
# Chrome 158 pinned (Chrome for Testing build + matching chromedriver), for selenium-based DAGs.
# Change CHROME_VERSION to move; versions: https://googlechromelabs.github.io/chrome-for-testing/
USER root
ARG CHROME_VERSION=158.0.8127.107
RUN apt-get update \
 && apt-get install -y --no-install-recommends wget unzip ca-certificates fonts-liberation \
 && cd /tmp \
 && wget -q https://storage.googleapis.com/chrome-for-testing-public/${CHROME_VERSION}/linux64/chrome-linux64.zip \
 && wget -q https://storage.googleapis.com/chrome-for-testing-public/${CHROME_VERSION}/linux64/chromedriver-linux64.zip \
 && unzip -q chrome-linux64.zip -d /opt && unzip -q chromedriver-linux64.zip -d /opt \
 && cat /opt/chrome-linux64/deb.deps \
 && DEPS=$(sed -E 's/[[:space:]]*\|.*//; s/[[:space:]]*\(.*\)//' /opt/chrome-linux64/deb.deps | tr ',' '\n' | tr -d ' ' | grep -v '^$' | sort -u) \
 && apt-get install -y --no-install-recommends $DEPS \
 && chmod 755 /opt/chrome-linux64/chrome /opt/chromedriver-linux64/chromedriver \
 && ln -sf /opt/chrome-linux64/chrome /usr/local/bin/google-chrome \
 && ln -sf /opt/chromedriver-linux64/chromedriver /usr/local/bin/chromedriver \
 && rm -f /tmp/*.zip && apt-get clean && rm -rf /var/lib/apt/lists/*
# Xvfb (virtual display; xauth is needed by xvfb-run) + GUI libs. Debian 13 names: libasound2t64, libatk-bridge2.0-0t64, libgtk-3-0t64;
# libappindicator1/libindicator7 -> libayatana-appindicator3-1; libgconf-2-4 no longer exists (dropped).
RUN apt-get update && apt-get install -y --no-install-recommends \
    xvfb xauth libnss3 libxss1 libayatana-appindicator3-1 \
    fonts-liberation libasound2t64 libatk-bridge2.0-0t64 libgtk-3-0t64 \
 && rm -rf /var/lib/apt/lists/*
USER airflow
# Python deps for the bronze dlt pipelines (versions as in the repo's requirements.txt where pinned)
RUN pip install --no-cache-dir \
    "dlt[postgres]==1.22.2" xmltodict "tenacity==9.1.4" "beautifulsoup4==4.13.4" "requests==2.32.5"
# browser automation libs (Chrome is installed above)
RUN pip install --no-cache-dir undetected-chromedriver selenium psutil
RUN pip install --no-cache-dir nodriver
